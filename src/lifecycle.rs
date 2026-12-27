//! Kalshi market discovery by stream (Dec 15): market_lifecycle_v2 on its OWN WebSocket connection, in its OWN OS
//! thread, so lifecycle traffic for every Kalshi market is parsed off the trading thread. Docs:
//! https://docs.kalshi.com/websockets/market-and-event-lifecycle, https://docs.kalshi.com/getting_started/market_lifecycle
//!
//! Sources, all pushed or already on disk (no REST snapshot, no polling of any venue):
//!   * Kalshi market_lifecycle_v2 "created": ticker + additional_metadata (event_ticker, strike_type, floor_strike,
//!     rules_primary) -> the logger's Kalshi crypto key (Fetch-KNs in pm-shadow.ps1, ported exactly).
//!   * the logger's state\stream-matches.json (seed + union, as before) and state\catalog\pmns__crypto.json (the PM
//!     crypto items the logger already keeps, keyed with the same key). A Kalshi "created" market becomes a match as soon
//!     as its key is in that PM catalog (logger rule: exact key match, PM end > now + 2 min).
//!   * drops: determined / settled; close_date_updated when the new close is at or before now + 2 min (a close moved into
//!     the future is a re-open, Kalshi sends activated after it, so it is not dropped).
//! Handoff: this thread builds the whole Matcher and the ticker/slug lists, then sends ONE Swap over a channel. The
//! trading thread picks it up with try_recv between frames and only moves the prebuilt pieces in.
use crate::discovery::{expired, poll_once, Universe};
use crate::matcher::{parse_matches, Match, Matcher};
use crate::tm::{self, Ts};
use rustc_hash::FxHashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc;
use std::time::{Duration, SystemTime};

pub const KNS_CRYPTO: [&str; 4] = ["KXBTCD", "KXETHD", "KXSOLD", "KXXRPD"];
pub const KNS_CRYPTO_15M: [&str; 8] = ["KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXBNB15M", "KXDOGE15M", "KXHYPE15M", "KXZEC15M"];
pub const CRYPTO_15M_COINS: [&str; 8] = ["btc", "eth", "sol", "xrp", "bnb", "doge", "hype", "zec"];
pub const CRYPTO_15M_STEP_US: Ts = 900 * 1_000_000;
pub const CRYPTO_15M_HORIZON_US: Ts = 3 * 3600 * 1_000_000;
const MONS: [&str; 12] = ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"];
pub const HORIZON_US: Ts = 60 * 86_400 * 1_000_000;
pub const NS_MIN_LEAD_US: Ts = 120 * 1_000_000;

#[derive(Debug, Clone, PartialEq)]
pub struct KCreated { pub ticker: String, pub event_ticker: String, pub strike_type: String, pub floor_strike: Option<f64>, pub rules_primary: String }

#[derive(Debug, PartialEq)]
pub enum Lc { Created(KCreated), Drop(String, &'static str), Reopen(String), Subscribed, Other }

/// One market_lifecycle_v2 frame.
pub fn parse(raw: &[u8], now_utc: Ts) -> Lc {
    let v: serde_json::Value = match serde_json::from_slice(raw) { Ok(v) => v, Err(_) => return Lc::Other };
    let typ = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
    if typ == "subscribed" { return Lc::Subscribed; }
    if typ != "market_lifecycle_v2" { return Lc::Other; }
    let m = match v.get("msg") { Some(m) => m, None => return Lc::Other };
    let tk = match m.get("market_ticker").and_then(|x| x.as_str()) { Some(t) if !t.is_empty() => t.to_string(), _ => return Lc::Other };
    match m.get("event_type").and_then(|x| x.as_str()).unwrap_or("") {
        "created" => {
            let md = m.get("additional_metadata").cloned().unwrap_or_default();
            let s = |k: &str| md.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
            let fl = md.get("floor_strike").and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())));
            Lc::Created(KCreated { ticker: tk, event_ticker: s("event_ticker"), strike_type: s("strike_type"), floor_strike: fl, rules_primary: s("rules_primary") })
        }
        "determined" => Lc::Drop(tk, "determined"),
        "settled" => Lc::Drop(tk, "settled"),
        "close_date_updated" => {
            let ct = m.get("close_ts").and_then(|x| x.as_i64());
            match ct { Some(c) if c * 1_000_000 > now_utc + NS_MIN_LEAD_US => Lc::Reopen(tk), _ => Lc::Drop(tk, "closed") }
        }
        "activated" => Lc::Reopen(tk),
        _ => Lc::Other,
    }
}

fn mon(s: &str) -> Option<i64> { ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"].iter().position(|m| *m == s).map(|i| i as i64 + 1) }
/// .NET ToString("0.########") / ("0.####"): fixed decimals, trailing zeros and dot trimmed
pub fn fmt_trim(x: f64, dec: usize) -> String {
    let s = format!("{:.*}", dec, x);
    if s.contains('.') { s.trim_end_matches('0').trim_end_matches('.').to_string() } else { s }
}

/// The logger's Kalshi crypto key (Fetch-KNs): Some((key, settle_utc, "Kalshi above F")).
pub fn kalshi_key(c: &KCreated, now_utc: Ts) -> Option<(String, Ts, String)> {
    let ser = c.event_ticker.split('-').next().unwrap_or("");
    if !KNS_CRYPTO.contains(&ser) { return None; }
    let coin = ser[2..5].to_lowercase();
    let f = c.floor_strike?;
    let rl = c.rules_primary.to_lowercase();
    if c.strike_type != "greater" || !rl.contains("simple average of the sixty seconds") || !rl.contains("cf benchmarks") { return None; }
    // event ticker suffix -YYMONDDHH (ET)
    let suf = c.event_ticker.rsplit('-').next()?;
    if suf.len() != 9 || !suf.is_ascii() { return None; }
    let (yy, mo, dd, hh) = (suf[0..2].parse::<i64>().ok()?, mon(&suf[2..5])?, suf[5..7].parse::<i64>().ok()?, suf[7..9].parse::<i64>().ok()?);
    if !(1..=31).contains(&dd) || hh > 23 { return None; }
    let et = tm::ymd_day(2000 + yy, mo, dd) * 86_400 * 1_000_000 + hh * 3_600 * 1_000_000;
    let settle = tm::et_to_utc(et);
    if !(settle > now_utc && settle < now_utc + HORIZON_US) { return None; }
    let fs = fmt_trim(f, 8);
    let dec = fs.find('.').map_or(0, |i| fs.len() - i - 1);
    let p = 10f64.powi(dec as i32);
    let ge = ((f * p).round() + 1.0) / p;
    let iso = tm::fmt_s(settle).replace(' ', "T") + "Z";
    Some((format!("{}|{}|ge|{}", coin, iso, fmt_trim(ge, 4)), settle, format!("Kalshi above {}", fs)))
}

/// Kalshi 15-minute crypto Up/Down key: Some((key, settle_utc, label)).
/// Event ticker suffix is `-YYMONDDHHMM` (ET close time). Both venues settle on CF Benchmarks 60-second simple average.
pub fn kalshi_key_15m(c: &KCreated, now_utc: Ts) -> Option<(String, Ts, String)> {
    let ser = c.event_ticker.split('-').next().unwrap_or("");
    if !KNS_CRYPTO_15M.contains(&ser) { return None; }
    let coin = ser[2..ser.len() - 3].to_lowercase();
    if crypto_15m_excluded(&coin) { return None; }
    let rl = c.rules_primary.to_lowercase();
    if c.strike_type != "greater_or_equal" || !rl.contains("simple average of the sixty seconds") || !rl.contains("cf benchmarks") { return None; }
    let suf = c.event_ticker.rsplit('-').next()?;
    if suf.len() != 11 || !suf.is_ascii() { return None; }
    let (yy, mo, dd, hh, mm) = (
        suf[0..2].parse::<i64>().ok()?,
        mon(&suf[2..5])?,
        suf[5..7].parse::<i64>().ok()?,
        suf[7..9].parse::<i64>().ok()?,
        suf[9..11].parse::<i64>().ok()?,
    );
    if !(1..=31).contains(&dd) || hh > 23 || mm > 59 { return None; }
    let et = tm::ymd_day(2000 + yy, mo, dd) * 86_400 * 1_000_000 + hh * 3_600 * 1_000_000 + mm * 60 * 1_000_000;
    let settle = tm::et_to_utc(et);
    if !(settle > now_utc && settle <= now_utc + CRYPTO_15M_HORIZON_US) { return None; }
    let iso = tm::fmt_s(settle).replace(' ', "T") + "Z";
    Some((format!("{}|{}|updown15m", coin, iso), settle, format!("{} Up 15m", coin.to_uppercase())))
}

/// PM US slug for a 15-minute crypto Up/Down market (uses window START time = settle_utc - 15 min, UTC).
pub fn derive_pm_15m(coin: &str, settle_utc: Ts) -> Option<PmItem> {
    if !CRYPTO_15M_COINS.contains(&coin) { return None; }
    let start_utc = settle_utc - CRYPTO_15M_STEP_US;
    let pre = if coin == "btc" { "cpc".to_string() } else { format!("cpc{}", coin) };
    let (y, mo, d, h, mi, _, _) = tm::parts(start_utc);
    let slug = format!("{}-{}-updown-15m-{:04}-{:02}-{:02}-{:02}{:02}z", pre, coin, y, mo, d, h, mi);
    let cu = coin.to_uppercase();
    let et = tm::utc_to_et(settle_utc);
    Some(PmItem {
        slug,
        cat: "crypto".into(),
        label: format!("{} Up 15m", cu),
        glabel: format!("{} Up or Down 15m ({} ET)", cu, tm::fmt_s(et)),
        end: Some(settle_utc),
    })
}

fn push_crypto_15m_window(settle: Ts, now_utc: Ts, out: &mut Vec<Match>) {
    let et = tm::utc_to_et(settle);
    let (y, mo, d, h, mi, _, _) = tm::parts(et);
    if !(1..=12).contains(&mo) { return; }
    let iso = tm::fmt_s(settle).replace(' ', "T") + "Z";
    for &coin in &CRYPTO_15M_COINS {
        if crypto_15m_excluded(coin) { continue; }
        let cu = coin.to_uppercase();
        let ktk = format!("KX{}15M-{:02}{}{:02}{:02}{:02}-{:02}", cu, y % 100, MONS[(mo - 1) as usize], d, h, mi, mi);
        let key = format!("{}|{}|updown15m", coin, iso);
        if let Some(pe) = derive_pm_15m(coin, settle) {
            let m = ns_match(&key, &pe, &ktk);
            if !expired(&m, now_utc) { out.push(m); }
        }
    }
}

/// Deterministic Kalshi + PM US pairs for the active 15-minute crypto window, optionally pre-seeding the next window
/// within `prewarm_s` seconds of rollover (and keeping the expiring window subscribed until settle so open unwinds retain live WS BBO).
pub fn seed_crypto_15m_with_prewarm(now_utc: Ts, prewarm_s: u32) -> Vec<Match> {
    let prewarm_us = (prewarm_s as i64).clamp(0, 300) * 1_000_000;
    let cur_settle = (now_utc.div_euclid(CRYPTO_15M_STEP_US) + 1) * CRYPTO_15M_STEP_US;
    let mut out = Vec::with_capacity(CRYPTO_15M_COINS.len() * 2);
    if prewarm_us == 0 {
        if cur_settle > now_utc + NS_MIN_LEAD_US { push_crypto_15m_window(cur_settle, now_utc, &mut out); }
    } else {
        if cur_settle > now_utc { push_crypto_15m_window(cur_settle, now_utc, &mut out); }
        if cur_settle - now_utc <= prewarm_us {
            push_crypto_15m_window(cur_settle + CRYPTO_15M_STEP_US, now_utc, &mut out);
        }
    }
    out
}

/// Deterministic Kalshi + PM US pairs for the currently active 15-minute crypto window (up to 8 matches).
pub fn seed_crypto_15m(now_utc: Ts) -> Vec<Match> {
    seed_crypto_15m_with_prewarm(now_utc, 0)
}

#[derive(Debug, Clone)]
pub struct PmItem { pub slug: String, pub cat: String, pub glabel: String, pub label: String, pub end: Option<Ts> }

/// state\catalog\pmns__crypto.json items -> key -> item
pub fn parse_pm_catalog(doc: &serde_json::Value) -> FxHashMap<String, PmItem> {
    let mut out = FxHashMap::default();
    for x in doc.get("items").and_then(|x| x.as_array()).into_iter().flatten() {
        let s = |k: &str| x.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
        if s("fam") != "crypto_above" || s("key").is_empty() || s("slug").is_empty() { continue; }
        out.insert(s("key"), PmItem { slug: s("slug"), cat: s("cat"), glabel: s("glabel"), label: s("label"), end: tm::parse_iso_utc(&s("end")) });
    }
    out
}

/// PM US slug for a Kalshi-derived key, so a new Kalshi market can be paired before the logger's PM catalog lists it.
/// Rule (100% on every historical pair): ET 17:00 Friday -> "wk", ET 17:00 other days -> "day", any other hour -> "hr" with HHMMz (UTC).
/// Coin prefix "cpc" for btc, "cpc<coin>" otherwise; date is the UTC settle date; decimals use "p" (1.1 -> 1p1).
pub fn derive_pm(key: &str, settle_utc: Ts) -> Option<PmItem> {
    let mut it = key.split('|');
    let (coin, _iso, ge, thr) = (it.next()?, it.next()?, it.next()?, it.next()?);
    if ge != "ge" || !["btc", "eth", "sol", "xrp"].contains(&coin) { return None; }
    let pre = if coin == "btc" { "cpc".to_string() } else { format!("cpc{}", coin) };
    let th = thr.replace('.', "p");
    let (y, mo, d, h, mi, _, _) = tm::parts(settle_utc);
    let date = format!("{:04}-{:02}-{:02}", y, mo, d);
    let et = tm::utc_to_et(settle_utc);
    let (_, _, _, eh, emi, _, _) = tm::parts(et);
    let wd = (tm::day(et) + 3).rem_euclid(7); // 0 = Monday
    let slug = if eh == 17 && emi == 0 {
        format!("{}-{}-above-{}-{}-{}", pre, coin, if wd == 4 { "wk" } else { "day" }, date, th)
    } else { format!("{}-{}-above-hr-{}-{:02}{:02}z-{}", pre, coin, date, h, mi, th) };
    let cu = coin.to_uppercase();
    Some(PmItem { slug, cat: "crypto".into(), label: format!("{} >= {}", cu, thr),
        glabel: format!("{} price at {} ET (above-threshold contracts)", cu, tm::fmt_s(et)), end: Some(settle_utc) })
}

/// The match the logger's ExportMatches would write for this pair (nsPairs).
pub fn ns_match(key: &str, pe: &PmItem, ktk: &str) -> Match {
    let lab = &pe.label;
    let st = pe.end.map(|e| tm::fmt_s(e).replace(' ', "T") + "Z").unwrap_or_default();
    let doc = serde_json::json!({"matches": [{"id": format!("ns|{}", key), "kind": "ns", "category": pe.cat, "event": pe.glabel, "start_utc": st,
        "side0": format!("Yes {}", lab), "side1": format!("No {}", lab),
        "legs": {"pm": [{"venue": "pm", "slug": pe.slug, "long": true, "disp": format!("Yes {}", lab)}, {"venue": "pm", "slug": pe.slug, "long": false, "disp": format!("No {}", lab)}],
                 "kalshi": [{"venue": "kalshi", "tk": ktk, "yes": true, "disp": format!("Yes {}", lab)}, {"venue": "kalshi", "tk": ktk, "yes": false, "disp": format!("No {}", lab)}]}}]});
    parse_matches(&doc).pop().unwrap()
}

/// Restrict both input files and generated pairs when only crypto 15m is enabled.
/// Reuse the configured exclusions. Never accept a daily/hourly ticker or PM slug.
pub fn in_crypto_15m_scope(m: &Match) -> bool {
    use crate::fees::Venue;
    if m.category != "crypto" || m.legs.len() != 2 || !m.id.ends_with("|updown15m") { return false; }
    let Some(coin) = m.id.strip_prefix("ns|").and_then(|s| s.split('|').next()) else { return false };
    if !CRYPTO_15M_COINS.contains(&coin) || crypto_15m_excluded(coin) { return false; }
    let Some(settle) = m.start_utc else { return false };
    if settle % CRYPTO_15M_STEP_US != 0 { return false; }
    let Some(pm) = derive_pm_15m(coin, settle) else { return false };
    let prefix = format!("KX{}15M-", coin.to_ascii_uppercase());
    let (mut k, mut p) = (false, false);
    for (v, legs) in &m.legs {
        match v {
            Venue::Kalshi => k = legs.iter().all(|l| l.otk.is_none()
                && l.tk.as_ref().is_some_and(|t| t.starts_with(&prefix))),
            Venue::Pm => p = legs.iter().all(|l| l.slug.as_deref() == Some(pm.slug.as_str())),
            _ => return false,
        }
    }
    k && p
}

/// Everything the discovery thread knows. Pure: tests drive it directly.
#[derive(Default)]
pub struct DiscState {
    pub file: Universe,
    pub pm_cat: FxHashMap<String, PmItem>,
    pub k_new: BTreeMap<String, (String, Ts)>,          // ticker -> (key, settle) from "created"
    pub dropped: BTreeMap<String, (Ts, &'static str)>,   // ticker -> (when, why)
    pub lc_frames: u64, pub lc_created: u64, pub lc_crypto: u64, pub lc_drops: u64,
    /// pair lifecycle markets with a derived PM slug when the catalog doesn't have them yet
    pub derive_slugs: bool,
    /// include native 15-minute crypto Up/Down pairs (deterministic current + next window + lifecycle)
    pub crypto_15m: bool,
    /// seconds before 15m rollover to pre-seed/pre-warm the upcoming window (0 = legacy)
    pub crypto_15m_prewarm_s: u32,
    /// when true, keep non-15m matches (hourly crypto, sports) alongside seeded 15m pairs
    pub crypto_15m_allow_other: bool,
}

impl DiscState {
    /// true when the live set may have changed
    pub fn on_frame(&mut self, raw: &[u8], now_utc: Ts) -> bool {
        self.lc_frames += 1;
        match parse(raw, now_utc) {
            Lc::Created(c) => {
                self.lc_created += 1;
                let k = if self.crypto_15m {
            kalshi_key_15m(&c, now_utc)
        } else {
            kalshi_key(&c, now_utc)
        };
                match k { Some((k, st, _)) => { self.lc_crypto += 1; self.dropped.remove(&c.ticker); self.k_new.insert(c.ticker, (k, st)); true } None => false }
            }
            Lc::Drop(tk, why) => { self.lc_drops += 1; self.dropped.insert(tk, (now_utc, why)); true }
            Lc::Reopen(tk) => self.dropped.remove(&tk).is_some(),
            _ => false,
        }
    }
    /// file matches (minus lifecycle drops) U lifecycle-created Kalshi markets paired with the logger's PM catalog
    pub fn live(&mut self, now_utc: Ts) -> Vec<Match> {
        self.k_new.retain(|_, (_, st)| now_utc < *st + crate::discovery::DROP_AFTER_START_US);
        self.dropped.retain(|_, (t, _)| now_utc - *t < 7 * 86_400 * 1_000_000);
        let dropped = &self.dropped;
        let hit = |m: &Match| m.legs.iter().any(|(_, ls)| ls.iter().any(|l| l.tk.as_ref().is_some_and(|t| dropped.contains_key(t)) || l.otk.as_ref().is_some_and(|t| dropped.contains_key(t))));
        let restrict_15m = self.crypto_15m && !self.crypto_15m_allow_other;
        let mut out: Vec<Match> = self.file.live(now_utc).into_iter().filter(|m| !hit(m) && (!restrict_15m || in_crypto_15m_scope(m))).collect();
        let mut ids: BTreeSet<String> = out.iter().map(|m| m.id.clone()).collect();
        let prewarm_us = (self.crypto_15m_prewarm_s as i64).clamp(0, 300) * 1_000_000;
        for (tk, (key, settle)) in &self.k_new {
            if dropped.contains_key(tk) { continue; }
            if key.ends_with("|updown15m") && now_utc < *settle - CRYPTO_15M_STEP_US - prewarm_us { continue; }
            let dv;
            let pe = match self.pm_cat.get(key) {
                Some(p) => p,
                None if self.derive_slugs => {
                    let derived = if key.ends_with("|updown15m") {
                        key.split('|').next().and_then(|coin| derive_pm_15m(coin, *settle))
                    } else {
                        derive_pm(key, *settle)
                    };
                    match derived { Some(p) => { dv = p; &dv } None => continue }
                }
                None => continue,
            };
            let keep_15m = prewarm_us > 0 && key.ends_with("|updown15m");
            if pe.end.is_some_and(|e| if keep_15m { e <= now_utc } else { e <= now_utc + NS_MIN_LEAD_US }) { continue; }
            let id = format!("ns|{}", key);
            if ids.contains(&id) { continue; }
            let m = ns_match(key, pe, tk);
            if !expired(&m, now_utc) && (!restrict_15m || in_crypto_15m_scope(&m)) { ids.insert(id); out.push(m); }
        }
        if self.crypto_15m {
            for m in seed_crypto_15m_with_prewarm(now_utc, self.crypto_15m_prewarm_s) {
                if !hit(&m) && ids.insert(m.id.clone()) { out.push(m); }
            }
        }
        out
    }
    /// lifecycle-only matches in the current live set (not in the file)
    pub fn lc_only(&self, live: &[Match]) -> usize { live.iter().filter(|m| m.legs.iter().any(|(_, ls)| ls[0].tk.as_ref().is_some_and(|t| self.k_new.contains_key(t)))).count() }
}

/// What the trading thread receives: everything prebuilt, including the diffs, so applying it is O(changes).
pub struct Swap {
    /// None = PM-only swap (overflow placement / ramp step); the matcher and Kalshi side are unchanged
    pub gen: u64, pub matcher: Option<Matcher>, pub remap: Vec<u32>,
    /// the PM subscription messages for pm_add/pm_del, planned and serialized on the discovery thread
    pub pm: crate::discovery::PmPrebuilt,
    pub k_add: Vec<String>, pub k_del: Vec<String>, pub pm_add: Vec<String>, pub pm_del: Vec<String>,
    pub live: usize, pub lc_only: usize, pub lc_frames: u64, pub lc_drops: u64,
}

/// What the trading thread currently holds (the discovery thread's view; it advances only on adopted swaps).
#[derive(Default, Clone)]
pub struct Held { pub ids: Vec<String>, pub tickers: BTreeSet<String>, pub slugs: BTreeSet<String> }

pub fn build_swap(st: &DiscState, live: Vec<Match>, categories: &[String], held: &Held, gen: u64) -> (Swap, Held) {
    let n = live.len();
    let lc_only = st.lc_only(&live);
    let matcher = Matcher::new(live, categories);
    let pos: FxHashMap<&str, u32> = held.ids.iter().enumerate().map(|(i, s)| (s.as_str(), i as u32)).collect();
    let remap: Vec<u32> = matcher.matches.iter().map(|m| pos.get(m.id.as_str()).copied().unwrap_or(u32::MAX)).collect();
    let tickers: BTreeSet<String> = matcher.kalshi_tickers().into_iter().collect();
    let slugs: BTreeSet<String> = matcher.pm_slugs().into_iter().collect();
    let k_add = tickers.difference(&held.tickers).cloned().collect();
    let k_del = held.tickers.difference(&tickers).cloned().collect();
    let pm_add = slugs.difference(&held.slugs).cloned().collect();
    let pm_del = held.slugs.difference(&slugs).cloned().collect();
    let nh = Held { ids: matcher.matches.iter().map(|m| m.id.clone()).collect(), tickers, slugs };
    (Swap { gen, matcher: Some(matcher), pm: Default::default(), remap, k_add, k_del, pm_add, pm_del, live: n, lc_only, lc_frames: st.lc_frames, lc_drops: st.lc_drops }, nh)
}

/// Where lifecycle frames come from: the real Kalshi WebSocket, or a channel (tests, benchmark).
pub enum LcSource { Kalshi { key_id: String, pem: String }, Chan(mpsc::Receiver<Vec<u8>>), None }

pub struct DiscCfg {
    pub matches_path: String, pub catalog_path: String, pub categories: Vec<String>, pub first_mtime: Option<SystemTime>, pub seed: Vec<Match>, pub source: LcSource,
    /// what the trading thread starts with (its initial matcher's ids, tickers, slugs)
    pub held: Held,
    /// the trading thread stores each swap's gen here once applied; the next swap waits for it (no skipped swaps)
    pub adopted: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// the PM subscription planner, already holding the trading thread's startup plan; owned by the discovery thread from here on
    pub pm: crate::discovery::PmPlanner,
    pub pm_shared: std::sync::Arc<crate::discovery::PmShared>,
}
/// minimum spacing between swaps (bursts of listings coalesce into one)
pub const SWAP_MIN_MS: u64 = 250;
/// On by default (PC test Dec 15: PM US accepts a not-yet-listed slug silently and streams it once listed, without
/// affecting the other slugs in the subscription). main clears it with --no-slug-derive.
pub static DERIVE_SLUGS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
/// Controlled by config `crypto_15m` (off by default).
pub static CRYPTO_15M: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Controlled by config `crypto_15m_prewarm_rollover_s` (0 = legacy).
pub static CRYPTO_15M_PREWARM_ROLLOVER_S: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static CRYPTO_15M_ONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
static CRYPTO_15M_EXCLUDE: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());
pub fn set_crypto_15m_exclude(coins: &[String]) {
    if let Ok(mut g) = CRYPTO_15M_EXCLUDE.write() {
        *g = coins.iter().map(|c| c.trim().to_lowercase()).filter(|c| !c.is_empty()).collect();
    }
}
fn crypto_15m_excluded(coin: &str) -> bool {
    CRYPTO_15M_EXCLUDE.read().map_or(false, |g| g.iter().any(|c| c == coin))
}
/// true while the lifecycle WebSocket is connected and Kalshi has acknowledged the market_lifecycle_v2 subscription
pub static LC_CONNECTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn catalog_path_for(matches_path: &str) -> String {
    let p = std::path::Path::new(matches_path);
    p.parent().unwrap_or(std::path::Path::new(".")).join("catalog").join("pmns__crypto.json").to_string_lossy().to_string()
}

/// The discovery thread. Never touches the trading thread's state; sends a Swap only when the live id set changed.
pub fn spawn(cfg: DiscCfg, log: fn(String)) -> mpsc::Receiver<Swap> {
    let (tx, rx) = mpsc::channel();
    std::thread::Builder::new().name("discovery".into()).spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("discovery runtime");
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, run(cfg, tx, log));
    }).expect("spawn discovery thread");
    rx
}

async fn run(cfg: DiscCfg, tx: mpsc::Sender<Swap>, log: fn(String)) {
    use std::cell::RefCell; use std::rc::Rc;
    let st = Rc::new(RefCell::new(DiscState {
        derive_slugs: DERIVE_SLUGS.load(std::sync::atomic::Ordering::Relaxed),
        crypto_15m: CRYPTO_15M.load(std::sync::atomic::Ordering::Relaxed),
        crypto_15m_prewarm_s: CRYPTO_15M_PREWARM_ROLLOVER_S.load(std::sync::atomic::Ordering::Relaxed) as u32,
        crypto_15m_allow_other: !CRYPTO_15M_ONLY.load(std::sync::atomic::Ordering::Relaxed),
        ..Default::default()
    }));
    st.borrow_mut().file.load(cfg.seed, tm::now_utc());
    let dirty = Rc::new(std::cell::Cell::new(true));
    match cfg.source {
        LcSource::Kalshi { key_id, pem } => {
            let (st2, d2) = (st.clone(), dirty.clone());
            tokio::task::spawn_local(async move {
                let signer = match crate::sign::Signer::kalshi_from_pem(&key_id, &pem) { Ok(s) => s, Err(e) => { log(format!("lifecycle: key: {}", e)); return } };
                drop(pem);
                lifecycle_ws(signer, move |raw| { if st2.borrow_mut().on_frame(raw, tm::now_utc()) { d2.set(true); } }, log).await
            });
        }
        LcSource::Chan(rx) => {
            let (st2, d2) = (st.clone(), dirty.clone());
            tokio::task::spawn_local(async move {
                loop {
                    let mut got = false;
                    while let Ok(raw) = rx.try_recv() { got = true; if st2.borrow_mut().on_frame(&raw, tm::now_utc()) { d2.set(true); } }
                    if !got { tokio::time::sleep(Duration::from_millis(2)).await; }
                }
            });
        }
        LcSource::None => {}
    }
    let mut mt_seen = cfg.first_mtime;
    let mut cat_seen: Option<SystemTime> = None;
    let mut held = cfg.held.clone();
    let mut planner = cfg.pm;
    let mut last_pm_retry = std::time::Instant::now();
    let wall = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64() * 1000.0).unwrap_or(0.0);
    let mut gen = 0u64;
    let mut last_swap = std::time::Instant::now() - Duration::from_secs(1);
    let mut last_files = std::time::Instant::now() - Duration::from_secs(10);
    let mut last_expiry = std::time::Instant::now();
    let mut last_15m_bucket = tm::now_utc().div_euclid(CRYPTO_15M_STEP_US);
    loop {
        if last_files.elapsed() >= Duration::from_millis(crate::discovery::WATCH_EVERY_MS) {
            last_files = std::time::Instant::now();
            if let Some(l) = poll_once(&cfg.matches_path, &mut mt_seen) { st.borrow_mut().file.load(l.matches, tm::now_utc()); dirty.set(true); }
            if let Ok(mt) = std::fs::metadata(&cfg.catalog_path).and_then(|m| m.modified()) {
                if Some(mt) != cat_seen {
                    if let Some(doc) = std::fs::read(&cfg.catalog_path).ok().and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok()) {
                        cat_seen = Some(mt); st.borrow_mut().pm_cat = parse_pm_catalog(&doc); dirty.set(true);
                    }
                }
            }
        }
        let b15 = tm::now_utc().div_euclid(CRYPTO_15M_STEP_US);
        if b15 != last_15m_bucket { last_15m_bucket = b15; dirty.set(true); }
        if last_expiry.elapsed() >= Duration::from_secs(2) { last_expiry = std::time::Instant::now(); dirty.set(true); }
        let in_flight = cfg.adopted.load(std::sync::atomic::Ordering::Acquire) != gen;
        if dirty.get() && !in_flight && last_swap.elapsed() >= Duration::from_millis(SWAP_MIN_MS) {
            dirty.set(false);
            let now = tm::now_utc();
            let live = st.borrow_mut().live(now);
            let same = live.len() == held.ids.len() && live.iter().zip(held.ids.iter()).all(|(m, id)| &m.id == id);
            if !same {
                let (mut sw, nh) = build_swap(&st.borrow(), live, &cfg.categories, &held, gen + 1);
                let (conn, gate) = cfg.pm_shared.view(planner.shards.len(), wall());
                let cmds = planner.apply_all(&sw.pm_add, &sw.pm_del, &conn, gate);
                sw.pm = planner.prebuilt(cmds);
                gen += 1; held = nh; last_swap = std::time::Instant::now(); last_pm_retry = last_swap;
                if tx.send(sw).is_err() { return; }
            }
        }
        // every 2 s: place slugs waiting in overflow (ramp step once the newest connection is up, or after a rejection wait)
        let in_flight = cfg.adopted.load(std::sync::atomic::Ordering::Acquire) != gen;
        if !in_flight && last_pm_retry.elapsed() >= Duration::from_secs(2) {
            last_pm_retry = std::time::Instant::now();
            if !planner.overflow.is_empty() {
                let (conn, gate) = cfg.pm_shared.view(planner.shards.len(), wall());
                let cmds = planner.apply_all(&[], &[], &conn, gate);
                if !cmds.is_empty() {
                    gen += 1;
                    let sw = Swap { gen, matcher: None, pm: planner.prebuilt(cmds), remap: vec![], k_add: vec![], k_del: vec![], pm_add: vec![], pm_del: vec![],
                        live: held.ids.len(), lc_only: 0, lc_frames: st.borrow().lc_frames, lc_drops: st.borrow().lc_drops };
                    if tx.send(sw).is_err() { return; }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One Kalshi WS connection subscribed to market_lifecycle_v2 only; reconnects with backoff 1..60 s.
async fn lifecycle_ws(signer: crate::sign::Signer, mut on: impl FnMut(&[u8]), log: fn(String)) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let mut bo = crate::feeds::Backoff::new();
    loop {
        let r: Result<(), String> = async {
            let req = crate::feeds::signed_request(crate::feeds::KALSHI_WS_HOST, crate::feeds::KALSHI_WS_PATH, &signer)?;
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {}", e))?;
            ws.send(Message::Text(serde_json::json!({"id": 1, "cmd": "subscribe", "params": {"channels": ["market_lifecycle_v2"]}}).to_string())).await.map_err(|e| e.to_string())?;
            log("lifecycle: connected, subscribed market_lifecycle_v2".into());
            bo.reset();
            while let Some(fr) = ws.next().await {
                match fr.map_err(|e| e.to_string())? {
                    Message::Text(t) => { if (t.contains("\"type\":\"subscribed\"") || t.contains("\"type\":\"market_lifecycle_v2\"")) && !LC_CONNECTED.swap(true, std::sync::atomic::Ordering::Relaxed) { log("lifecycle: subscription acknowledged".into()); } on(t.as_bytes()) }
                    Message::Binary(b) => on(&b),
                    Message::Ping(p) => { let _ = ws.send(Message::Pong(p)).await; }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            Err("socket closed".into())
        }.await;
        LC_CONNECTED.store(false, std::sync::atomic::Ordering::Relaxed);
        let w = bo.next();
        log(format!("lifecycle feed dropped ({}); retry in {:.0}s", r.err().unwrap_or_default(), w));
        tokio::time::sleep(Duration::from_secs_f64(w)).await;
    }
}
