//! The trader's own Kalshi order-book feed state (port of kfeed.py, pt129): local book per ticker with Kalshi's
//! timestamps, health, lag (receive - sending_ts less the 60 s minimum gap = clock offset), quote age by Kalshi's
//! clock. Parsing uses sonic-rs (SIMD JSON) straight into typed structs; prices are kept as integer 1/10000 dollars.
use crate::engine::KView;
use rustc_hash::FxHashMap;
use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use std::collections::{BTreeMap, VecDeque};

/// number or numeric string (Kalshi *_fp / *_dollars fields are strings)
#[derive(Clone, Copy, Debug, Default)]
pub struct Num(pub f64);
impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Num, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Num;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("number or numeric string") }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Num, E> { Ok(Num(v)) }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Num, E> { Ok(Num(v as f64)) }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Num, E> { Ok(Num(v as f64)) }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Num, E> { Ok(Num(v.trim().parse().unwrap_or(0.0))) }
            fn visit_unit<E: de::Error>(self) -> Result<Num, E> { Ok(Num(0.0)) }
        }
        d.deserialize_any(V)
    }
}

#[derive(Deserialize, Debug, Default)]
pub struct KMsgBody<'a> {
    #[serde(borrow, default)] pub market_ticker: Option<&'a str>,
    #[serde(default)] pub yes_dollars_fp: Option<Vec<(Num, Num)>>,
    #[serde(default)] pub no_dollars_fp: Option<Vec<(Num, Num)>>,
    #[serde(default)] pub yes_dollars: Option<Vec<(Num, Num)>>,
    #[serde(default)] pub no_dollars: Option<Vec<(Num, Num)>>,
    #[serde(default)] pub price_dollars: Option<Num>,
    #[serde(default)] pub delta_fp: Option<Num>,
    #[serde(default)] pub delta: Option<Num>,
    #[serde(borrow, default)] pub side: Option<&'a str>,
    #[serde(default)] pub ts_ms: Option<Num>,
    #[serde(default)] pub sending_ts_ms: Option<Num>,
    #[serde(default)] pub sid: Option<i64>,
}
#[derive(Deserialize, Debug)]
pub struct KMsg<'a> {
    #[serde(borrow, rename = "type", default)] pub typ: Option<&'a str>,
    #[serde(default)] pub sid: Option<i64>,
    #[serde(default)] pub seq: Option<i64>,
    #[serde(borrow, default)] pub msg: Option<KMsgBody<'a>>,
    #[serde(default)] pub sending_ts_ms: Option<Num>,
}

#[inline] fn pk(p: f64) -> u32 { (p * 10000.0).round() as u32 }

#[derive(Default, Debug, Clone)]
pub struct KBook { pub yes: BTreeMap<u32, f64>, pub no: BTreeMap<u32, f64>, pub seq_ok: bool, pub t_kalshi_ms: Option<f64>, pub t_recv_ms: Option<f64> }
impl KBook {
    pub fn snapshot(&mut self, b: &KMsgBody) {
        let ys = b.yes_dollars_fp.as_ref().or(b.yes_dollars.as_ref());
        let ns = b.no_dollars_fp.as_ref().or(b.no_dollars.as_ref());
        self.yes = ys.map(|v| v.iter().filter(|x| x.1 .0 > 0.0).map(|x| (pk(x.0 .0), x.1 .0)).collect()).unwrap_or_default();
        self.no = ns.map(|v| v.iter().filter(|x| x.1 .0 > 0.0).map(|x| (pk(x.0 .0), x.1 .0)).collect()).unwrap_or_default();
        self.seq_ok = true;
    }
    pub fn delta(&mut self, b: &KMsgBody) {
        let side = if b.side == Some("yes") { &mut self.yes } else { &mut self.no };
        let p = pk(b.price_dollars.map(|x| x.0).unwrap_or(0.0));
        let d = b.delta_fp.or(b.delta).map(|x| x.0).unwrap_or(0.0);
        let q = side.get(&p).copied().unwrap_or(0.0) + d;
        if q > 1e-9 { side.insert(p, q); } else { side.remove(&p); }
    }
    /// (price, size) to BUY yes/no: YES ask = 1 - best NO bid
    pub fn ask(&self, yes: bool) -> Option<(f64, f64)> {
        let opp = if yes { &self.no } else { &self.yes };
        opp.last_key_value().map(|(p, q)| (crate::pyfmt::round(1.0 - *p as f64 / 10000.0, 4), *q))
    }
    pub fn best_bid(&self, yes: bool) -> Option<(f64, f64)> { let s = if yes { &self.yes } else { &self.no }; s.last_key_value().map(|(p, q)| (*p as f64 / 10000.0, *q)) }
    /// r21: cumulative resting ask size for the yes/no side across every level priced <= max_px (an ask is
    /// 1 - opposite bid), walking from the best ask outward and stopping at the first level above max_px.
    pub fn depth_up_to(&self, yes: bool, max_px: f64) -> f64 {
        let opp = if yes { &self.no } else { &self.yes };
        let mut tot = 0.0;
        for (p, q) in opp.iter().rev() {
            if crate::pyfmt::round(1.0 - *p as f64 / 10000.0, 4) > max_px + 1e-9 { break; }
            tot += *q;
        }
        tot
    }
}

pub struct KFeed {
    pub books: FxHashMap<String, KBook>,
    pub wanted: Vec<String>,
    pub pending: Vec<String>,
    pub max_tickers: usize,
    pub silent_s: f64,
    pub connected: bool,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub last_kalshi_ms: Option<f64>,
    pub last_recv_ms: Option<f64>,
    pub lag_ms: Option<f64>,
    gaps: VecDeque<(f64, f64)>,
    pub offset_ms: f64,
    pub need_resnap: bool,
    /// tickers dropped mid-run, waiting for an update_subscription delete_markets (sent once the sid is known)
    pub removed: Vec<String>,
    /// a subscribe command went out on this connection (its sid may not be back yet)
    pub sub_sent: bool,
    /// want() calls refused by the max_tickers cap since the last sync_to
    pub refused: usize,
    pub msgs: u64,
}

#[derive(Debug)]
pub enum Handled { Ignored, Subscribed, Book(String), Gap }

impl KFeed {
    pub fn new(max_tickers: usize) -> KFeed {
        KFeed { books: FxHashMap::default(), wanted: vec![], pending: vec![], max_tickers, silent_s: 15.0, connected: false, sid: None, seq: None,
            last_kalshi_ms: None, last_recv_ms: None, lag_ms: None, gaps: VecDeque::new(), offset_ms: 0.0, need_resnap: false, msgs: 0, removed: vec![], sub_sent: false, refused: 0 }
    }
    pub fn want(&mut self, tk: &str) {
        if tk.is_empty() || self.books.contains_key(tk) { return; }
        if self.wanted.len() >= self.max_tickers { self.refused += 1; return; }
        self.wanted.push(tk.to_string());
        self.books.insert(tk.to_string(), KBook::default());
        self.pending.push(tk.to_string());
    }
    pub fn on_connect(&mut self) { self.connected = true; self.sid = None; self.seq = None; for b in self.books.values_mut() { b.seq_ok = false; } self.pending = self.wanted.clone(); self.removed.clear(); self.sub_sent = false; }
    /// Drop a ticker mid-run (expired or no longer matched): its book goes now, the WS unsubscribe follows on the next tick.
    pub fn unwant(&mut self, tk: &str) {
        let Some(i) = self.wanted.iter().position(|x| x == tk) else { return };
        self.wanted.remove(i);
        self.books.remove(tk);
        let was_pending = if let Some(j) = self.pending.iter().position(|x| x == tk) { self.pending.remove(j); true } else { false };
        if self.connected && self.sub_sent && !was_pending { self.removed.push(tk.to_string()); }
    }
    /// unwant() for a batch in one pass over wanted/pending (mid-run swaps). Returns how many were dropped.
    pub fn unwant_many(&mut self, ds: &rustc_hash::FxHashSet<&str>) -> usize {
        if !self.wanted.iter().any(|t| ds.contains(t.as_str())) { return 0; }
        let pend: rustc_hash::FxHashSet<String> = self.pending.iter().filter(|t| ds.contains(t.as_str())).cloned().collect();
        let mut n = 0;
        let live = self.connected && self.sub_sent;
        let mut gone = vec![];
        self.wanted.retain(|t| if ds.contains(t.as_str()) { gone.push(t.clone()); false } else { true });
        for t in gone { self.books.remove(&t); n += 1; if live && !pend.contains(&t) { self.removed.push(t); } }
        if !pend.is_empty() { self.pending.retain(|t| !pend.contains(t)); }
        n
    }
    /// Make the subscription set equal to want (sorted, capped at max_tickers). Returns (added, dropped, refused by cap).
    pub fn sync_to(&mut self, want: &[String]) -> (usize, usize, usize) {
        let ws: rustc_hash::FxHashSet<&str> = want.iter().map(|x| x.as_str()).collect();
        let gone: Vec<String> = self.wanted.iter().filter(|t| !ws.contains(t.as_str())).cloned().collect();
        for t in &gone { self.unwant(t); }
        self.refused = 0;
        let before = self.wanted.len();
        for t in want { self.want(t); }
        (self.wanted.len() - before, gone.len(), self.refused)
    }
    /// WS commands due now (called from the feed's 50 ms tick, never from the frame path). The first subscribe on a
    /// connection makes the sid; later adds/drops wait for it so everything stays on ONE subscription (one seq stream).
    pub fn take_cmds(&mut self, id: &mut u64) -> Vec<String> {
        let mut out = vec![];
        if !self.connected { return out; }
        if self.sid.is_none() {
            if !self.sub_sent && !self.pending.is_empty() {
                let add = std::mem::take(&mut self.pending);
                *id += 1; out.push(self.subscribe_msg(*id, &add)); self.sub_sent = true;
            }
            return out;
        }
        if !self.pending.is_empty() { let add = std::mem::take(&mut self.pending); *id += 1; out.push(self.subscribe_msg(*id, &add)); }
        if !self.removed.is_empty() { let rm = std::mem::take(&mut self.removed); *id += 1; out.push(self.delete_msg(*id, &rm)); }
        if std::mem::replace(&mut self.need_resnap, false) { *id += 1; if let Some(m) = self.resnap_msg(*id) { out.push(m); } }
        out
    }
    pub fn delete_msg(&self, id: u64, tickers: &[String]) -> String {
        serde_json::json!({"id": id, "cmd": "update_subscription", "params": {"sids": [self.sid.unwrap_or(0)], "market_tickers": tickers, "action": "delete_markets"}}).to_string()
    }
    pub fn on_disconnect(&mut self) { self.connected = false; }
    pub fn health(&self, now_ms: f64) -> (bool, &'static str) {
        if !self.connected { return (false, "kalshi feed disconnected"); }
        match self.last_recv_ms { Some(r) if now_ms - r <= self.silent_s * 1000.0 => (true, ""), _ => (false, "kalshi feed silent") }
    }
    pub fn view(&self, tk: &str, yes: bool, now_ms: f64) -> KView {
        let (mut ok, mut why) = self.health(now_ms);
        let b = self.books.get(tk);
        if ok && b.map_or(true, |b| !b.seq_ok) { ok = false; why = "kalshi feed has no book for ticker"; }
        let q = if ok { b.and_then(|b| b.ask(yes)) } else { None };
        let age = self.last_kalshi_ms.map(|k| (now_ms - self.offset_ms) - k);
        if ok && q.is_none() { ok = false; why = "kalshi feed: no offers on that side"; }
        KView { ok, why, px: q.map(|x| x.0), size: q.map(|x| x.1).unwrap_or(0.0), age_ms: age, lag_ms: self.lag_ms }
    }
    fn time(&mut self, sts: Option<f64>, now_ms: f64) {
        self.last_recv_ms = Some(now_ms);
        let sts = match sts { Some(s) => s, None => return };
        let g = now_ms - sts;
        // sliding 60 s minimum of (recv - sending) as a monotonic deque: O(1) amortised, same value as min() over the window
        while let Some(b) = self.gaps.back() { if b.1 >= g { self.gaps.pop_back(); } else { break; } }
        self.gaps.push_back((now_ms, g));
        while let Some(f) = self.gaps.front() { if now_ms - f.0 > 60000.0 { self.gaps.pop_front(); } else { break; } }
        self.offset_ms = self.gaps.front().map_or(g, |x| x.1);
        self.lag_ms = Some((g - self.offset_ms).max(0.0));
        self.last_kalshi_ms = Some(self.last_kalshi_ms.map_or(sts, |l| l.max(sts)));
    }
    /// One text frame (kfeed.handle). Returns the ticker whose book changed.
    pub fn handle(&mut self, raw: &[u8], now_ms: f64) -> Handled {
        self.msgs += 1;
        let m: KMsg = match sonic_rs::from_slice(raw) { Ok(m) => m, Err(_) => return Handled::Ignored };
        let typ = m.typ.unwrap_or("");
        if typ != "orderbook_snapshot" && typ != "orderbook_delta" {
            if typ == "subscribed" {
                self.sid = m.msg.and_then(|b| b.sid).or(m.sid);
                return Handled::Subscribed;
            }
            if typ == "ok" {
                // Kalshi update_subscription (add_markets/delete_markets/get_snapshot) replies with
                // {"type":"ok","sid":...,"seq":N,...} on the same subscription seq stream. Advance
                // self.seq only when contiguous and on the same sid so the next delta does not
                // trigger a false Gap that wipes all books on every market rollover.
                if let Some(s) = m.seq {
                    let sid_ok = match (self.sid, m.sid) { (Some(a), Some(b)) => a == b, _ => true };
                    if sid_ok && self.seq.map_or(true, |p| s == p + 1) {
                        self.seq = Some(s);
                    }
                }
            }
            return Handled::Ignored;
        }
        let body = m.msg.unwrap_or_default();
        let sts = body.sending_ts_ms.or(m.sending_ts_ms).or(body.ts_ms).map(|x| x.0);
        self.time(sts, now_ms);
        if self.sid.is_none() && m.sid.is_some() { self.sid = m.sid; }
        let gap = matches!((m.seq, self.seq), (Some(s), Some(p)) if s != p + 1) && typ == "orderbook_delta";
        if m.seq.is_some() { self.seq = m.seq; }
        if gap { for b in self.books.values_mut() { b.seq_ok = false; } self.need_resnap = true; return Handled::Gap; }
        let tk = match body.market_ticker { Some(t) => t, None => return Handled::Ignored };
        let b = match self.books.get_mut(tk) { Some(b) => b, None => return Handled::Ignored };
        if typ == "orderbook_snapshot" { b.snapshot(&body); } else if b.seq_ok { b.delta(&body); }
        if let Some(ts) = body.ts_ms { b.t_kalshi_ms = Some(ts.0); }
        b.t_recv_ms = self.last_recv_ms;
        Handled::Book(tk.to_string())
    }
    pub fn subscribe_msg(&self, id: u64, tickers: &[String]) -> String {
        match self.sid {
            None => serde_json::json!({"id": id, "cmd": "subscribe", "params": {"channels": ["orderbook_delta"], "market_tickers": tickers}}).to_string(),
            Some(sid) => serde_json::json!({"id": id, "cmd": "update_subscription", "params": {"sids": [sid], "market_tickers": tickers, "action": "add_markets"}}).to_string(),
        }
    }
    pub fn resnap_msg(&self, id: u64) -> Option<String> {
        self.sid.map(|sid| serde_json::json!({"id": id, "cmd": "update_subscription", "params": {"sids": [sid], "market_tickers": self.wanted, "action": "get_snapshot"}}).to_string())
    }
}

/// Read access to the Kalshi books by ticker: one KFeed, or every shard of a KFeedSet (same books, same fields).
pub trait KBooks { fn book(&self, tk: &str) -> Option<&KBook>; }
impl KBooks for KFeed { #[inline] fn book(&self, tk: &str) -> Option<&KBook> { self.books.get(tk) } }

/// Up to N Kalshi WS connections (kfeed_connections), each its own KFeed (own subscription, sid, seq stream, health,
/// timing) holding at most kfeed_max_tickers tickers. Tickers fill shard 0 first, then shard 1, ...; a ticker keeps its
/// shard until it is dropped. With <= kfeed_max_tickers tickers only shard 0 exists, exactly the single-connection feed.
/// Shard i > 0 connects only while it has tickers. The feed-health gate needs every ACTIVE shard healthy.
pub struct KFeedSet { pub shards: Vec<KFeed> }
impl KBooks for KFeedSet {
    #[inline] fn book(&self, tk: &str) -> Option<&KBook> { for s in &self.shards { if let Some(b) = s.books.get(tk) { return Some(b); } } None }
}
impl KFeedSet {
    pub fn new(max_tickers_per_conn: usize, conns: usize) -> KFeedSet { KFeedSet { shards: (0..conns.max(1)).map(|_| KFeed::new(max_tickers_per_conn)).collect() } }
    pub fn wanted_len(&self) -> usize { self.shards.iter().map(|s| s.wanted.len()).sum() }
    /// shard 0 is always active (as the single feed was); a later shard is active while it has tickers
    pub fn active(&self, i: usize) -> bool { i == 0 || !self.shards[i].wanted.is_empty() }
    pub fn n_active(&self) -> usize { (0..self.shards.len()).filter(|&i| self.active(i)).count() }
    /// Make the subscription set equal to want (sorted, per-shard cap). Returns (added, dropped, refused by the caps).
    pub fn sync_to(&mut self, want: &[String]) -> (usize, usize, usize) {
        let ws: rustc_hash::FxHashSet<&str> = want.iter().map(|x| x.as_str()).collect();
        let mut dropped = 0usize;
        for s in self.shards.iter_mut() {
            let gone: Vec<String> = s.wanted.iter().filter(|t| !ws.contains(t.as_str())).cloned().collect();
            for t in &gone { s.unwant(t); }
            dropped += gone.len();
            s.refused = 0;
        }
        let before = self.wanted_len();
        let mut refused = 0usize;
        for t in want {
            if t.is_empty() || self.book(t).is_some() { continue; }
            match self.shards.iter_mut().find(|s| s.wanted.len() < s.max_tickers) { Some(s) => s.want(t), None => refused += 1 }
        }
        (self.wanted_len() - before, dropped, refused)
    }
    pub fn has_room(&self) -> bool { self.shards.iter().any(|s| s.wanted.len() < s.max_tickers) }
    /// Mid-run diff (precomputed off-thread): returns (added, dropped, tickers refused by the caps, to retry later).
    pub fn apply_diff(&mut self, add: &[String], del: &[String]) -> (usize, usize, Vec<String>) {
        let mut dropped = 0;
        if !del.is_empty() {
            let ds: rustc_hash::FxHashSet<&str> = del.iter().map(|x| x.as_str()).collect();
            for s in self.shards.iter_mut() { dropped += s.unwant_many(&ds); }
        }
        let (mut added, mut refused) = (0, vec![]);
        for t in add {
            if t.is_empty() || self.book(t).is_some() { continue; }
            match self.shards.iter_mut().find(|s| s.wanted.len() < s.max_tickers) { Some(s) => { s.want(t); added += 1; } None => refused.push(t.clone()) }
        }
        (added, dropped, refused)
    }
    /// (ok, why): the first active shard that is not healthy decides
    pub fn health(&self, now_ms: f64) -> (bool, &'static str) {
        for (i, s) in self.shards.iter().enumerate() { if !self.active(i) { continue; } let h = s.health(now_ms); if !h.0 { return h; } }
        (true, "")
    }
    /// the ticker's own shard decides health, lag and age (a single shard behaves exactly as KFeed::view)
    pub fn view(&self, tk: &str, yes: bool, now_ms: f64) -> KView {
        self.shards.iter().find(|s| s.books.contains_key(tk)).unwrap_or(&self.shards[0]).view(tk, yes, now_ms)
    }
    /// the "kalshi" object of status.json: same keys as before (worst case over the active shards) plus per-connection detail
    pub fn status_json(&self, now: f64) -> serde_json::Value {
        let act: Vec<&KFeed> = self.shards.iter().enumerate().filter(|(i, _)| self.active(*i)).map(|(_, s)| s).collect();
        let max_opt = |it: Vec<Option<f64>>| -> Option<f64> { it.into_iter().flatten().fold(None, |a: Option<f64>, x| Some(a.map_or(x, |y| y.max(x)))) };
        let books_ok = |s: &KFeed| s.books.values().filter(|b| b.seq_ok).count();
        serde_json::json!({
            "connected": act.iter().all(|s| s.connected), "msgs": self.shards.iter().map(|s| s.msgs).sum::<u64>(),
            "books_ok": self.shards.iter().map(|s| books_ok(s)).sum::<usize>(), "wanted": self.wanted_len(),
            "lag_ms": max_opt(act.iter().map(|s| s.lag_ms).collect()), "offset_ms": self.shards[0].offset_ms,
            "last_recv_age_ms": max_opt(act.iter().map(|s| s.last_recv_ms.map(|r| now - r)).collect()),
            "kalshi_clock_age_ms": max_opt(act.iter().map(|s| s.last_kalshi_ms.map(|k| (now - s.offset_ms) - k)).collect()),
            "conns": self.shards.iter().enumerate().map(|(i, s)| serde_json::json!({"wanted": s.wanted.len(), "books_ok": books_ok(s), "connected": s.connected, "active": self.active(i)})).collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod offset_window_t {
    use super::*;
    #[test]
    fn sliding_min_matches_naive() {
        let mut k = KFeed::new(1);
        let mut naive: Vec<(f64, f64)> = vec![];
        let mut x: u64 = 7;
        for i in 0..5000 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let now = i as f64 * 37.0;
            let sts = now - ((x >> 33) % 900) as f64;
            k.time(Some(sts), now);
            let g = now - sts;
            naive.push((now, g));
            naive.retain(|e| now - e.0 <= 60000.0);
            let want = naive.iter().map(|e| e.1).fold(f64::INFINITY, f64::min);
            assert_eq!(k.offset_ms, want);
            assert_eq!(k.lag_ms, Some((g - want).max(0.0)));
        }
    }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn r21_depth_up_to_sums_levels_at_or_below_max_px() {
        // Yes asks are 1 - No bids: No bids 0.70 x2, 0.69 x3, 0.68 x5 -> Yes asks 0.30 x2, 0.31 x3, 0.32 x5
        let mut b = KBook { yes: BTreeMap::new(), no: BTreeMap::new(), seq_ok: true, t_kalshi_ms: None, t_recv_ms: None };
        b.no.insert(7000, 2.0); b.no.insert(6900, 3.0); b.no.insert(6800, 5.0);
        b.yes.insert(2500, 7.0); // Yes bid 0.25 -> No ask 0.75
        assert_eq!(b.ask(true), Some((0.30, 2.0)));
        assert_eq!(b.depth_up_to(true, 0.30), 2.0);
        assert_eq!(b.depth_up_to(true, 0.31), 5.0);
        assert_eq!(b.depth_up_to(true, 0.315), 5.0); // excludes 0.32
        assert_eq!(b.depth_up_to(true, 0.32), 10.0);
        assert_eq!(b.depth_up_to(true, 0.99), 10.0);
        assert_eq!(b.depth_up_to(true, 0.299), 0.0); // best ask above limit -> nothing
        assert_eq!(b.depth_up_to(false, 0.75), 7.0);
        assert_eq!(b.depth_up_to(false, 0.74), 0.0);
        let empty = KBook { yes: BTreeMap::new(), no: BTreeMap::new(), seq_ok: true, t_kalshi_ms: None, t_recv_ms: None };
        assert_eq!(empty.depth_up_to(true, 0.99), 0.0);
    }
    fn feed() -> KFeed { let mut f = KFeed::new(300); f.want("KXBTCD-X"); f.on_connect(); f }
    #[test]
    fn snapshot_delta_view() {
        let mut f = feed();
        let snap = br#"{"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[["0.4000","10.00"],["0.4200","3.00"]],"no_dollars_fp":[["0.5500","2.00"],["0.5700","5.00"]],"ts_ms":1000,"sending_ts_ms":1000}}"#;
        assert!(matches!(f.handle(snap, 1020.0), Handled::Book(_)));
        let v = f.view("KXBTCD-X", true, 1030.0);
        assert!(v.ok); assert_eq!(v.px, Some(0.43)); assert_eq!(v.size, 5.0); // YES ask = 1 - best NO bid 0.57
        let v = f.view("KXBTCD-X", false, 1030.0); assert_eq!(v.px, Some(0.58)); assert_eq!(v.size, 3.0);
        let d = br#"{"type":"orderbook_delta","sid":1,"seq":2,"msg":{"market_ticker":"KXBTCD-X","price_dollars":"0.5700","delta_fp":"-5.00","side":"no","ts_ms":1100,"sending_ts_ms":1100}}"#;
        f.handle(d, 1150.0);
        let v = f.view("KXBTCD-X", true, 1160.0); assert_eq!(v.px, Some(0.45)); assert_eq!(v.size, 2.0);
        assert_eq!(v.lag_ms, Some(30.0)); // gap 50 - min gap 20
        assert!((v.age_ms.unwrap() - 40.0).abs() < 1e-9); // 1160 - offset 20 - 1100
    }
    #[test]
    fn seq_gap_blocks_until_snapshot() {
        let mut f = feed();
        f.handle(br#"{"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[["0.4","1"]],"no_dollars_fp":[["0.5","1"]],"sending_ts_ms":1}}"#, 2.0);
        assert!(matches!(f.handle(br#"{"type":"orderbook_delta","sid":1,"seq":5,"msg":{"market_ticker":"KXBTCD-X","price_dollars":"0.5","delta_fp":"1","side":"no","sending_ts_ms":3}}"#, 4.0), Handled::Gap));
        let v = f.view("KXBTCD-X", true, 5.0); assert!(!v.ok); assert_eq!(v.why, "kalshi feed has no book for ticker");
        assert!(f.need_resnap);
    }
    #[test]
    fn ok_frame_advances_contiguous_seq_no_false_gap() {
        let mut f = feed();
        f.handle(br#"{"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[["0.4","1"]],"no_dollars_fp":[["0.5","5"]],"sending_ts_ms":1}}"#, 2.0);
        // Kalshi update_subscription ("add_markets"/"delete_markets") ok frame consumes seq=2.
        let ok_msg = br#"{"id":123,"sid":1,"seq":2,"type":"ok","sending_ts_ms":2,"msg":{"market_tickers":["KXBTCD-X"]}}"#;
        assert!(matches!(f.handle(ok_msg, 3.0), Handled::Ignored));
        assert_eq!(f.seq, Some(2));
        // Next delta at seq=3 must apply cleanly without triggering a false Gap.
        let d = br#"{"type":"orderbook_delta","sid":1,"seq":3,"msg":{"market_ticker":"KXBTCD-X","price_dollars":"0.5","delta_fp":"2","side":"no","sending_ts_ms":3}}"#;
        assert!(matches!(f.handle(d, 4.0), Handled::Book(_)));
        assert!(!f.need_resnap);
        let v = f.view("KXBTCD-X", true, 5.0);
        assert!(v.ok);
        assert_eq!(v.size, 7.0);
    }
    #[test]
    fn ok_frame_noncontiguous_or_wrong_sid_does_not_mask_gap() {
        let mut f = feed();
        f.handle(br#"{"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[["0.4","1"]],"no_dollars_fp":[["0.5","5"]],"sending_ts_ms":1}}"#, 2.0);
        // Wrong sid: must not advance seq.
        assert!(matches!(f.handle(br#"{"id":1,"sid":99,"seq":2,"type":"ok","msg":{"market_tickers":["KXBTCD-X"]}}"#, 3.0), Handled::Ignored));
        assert_eq!(f.seq, Some(1));
        // Non-contiguous ok (seq=5 after seq=1): must not advance seq or mask the dropped deltas.
        assert!(matches!(f.handle(br#"{"id":2,"sid":1,"seq":5,"type":"ok","msg":{"market_tickers":["KXBTCD-X"]}}"#, 3.0), Handled::Ignored));
        assert_eq!(f.seq, Some(1));
        let d = br#"{"type":"orderbook_delta","sid":1,"seq":6,"msg":{"market_ticker":"KXBTCD-X","price_dollars":"0.5","delta_fp":"1","side":"no","sending_ts_ms":4}}"#;
        assert!(matches!(f.handle(d, 5.0), Handled::Gap));
        assert!(f.need_resnap);
    }
    #[test]
    fn health_silent_and_disconnected() {
        let mut f = feed();
        f.handle(br#"{"type":"orderbook_snapshot","seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[],"no_dollars_fp":[["0.5","1"]],"sending_ts_ms":1}}"#, 2.0);
        assert_eq!(f.health(2.0 + 15001.0).1, "kalshi feed silent");
        f.on_disconnect(); assert_eq!(f.health(3.0).1, "kalshi feed disconnected");
    }
    #[test]
    fn max_tickers_and_messages() {
        let mut f = KFeed::new(2); f.want("A"); f.want("B"); f.want("C"); assert_eq!(f.wanted.len(), 2);
        assert!(f.subscribe_msg(1, &f.wanted.clone()).contains("\"subscribe\""));
        f.sid = Some(9); assert!(f.subscribe_msg(2, &["Z".into()]).contains("add_markets"));
    }
}

#[cfg(test)]
mod shard_t {
    use super::*;
    fn tks(n: usize) -> Vec<String> { (0..n).map(|i| format!("KXBTCD-T{:04}", i)).collect() }
    fn snap(tk: &str, seq: i64, ts: u64) -> String { format!(r#"{{"type":"orderbook_snapshot","sid":1,"seq":{},"msg":{{"market_ticker":"{}","yes_dollars_fp":[["0.40","10"]],"no_dollars_fp":[["0.55","4"]],"ts_ms":{},"sending_ts_ms":{}}}}}"#, seq, tk, ts, ts) }
    #[test]
    fn splits_345_into_300_and_45() {
        let mut s = KFeedSet::new(300, 2);
        let t = tks(345);
        assert_eq!(s.sync_to(&t), (345, 0, 0));
        assert_eq!((s.shards[0].wanted.len(), s.shards[1].wanted.len(), s.wanted_len(), s.n_active()), (300, 45, 345, 2));
        assert_eq!(s.shards[0].wanted[0], "KXBTCD-T0000"); assert_eq!(s.shards[1].wanted[0], "KXBTCD-T0300");
        // no ticker on both shards
        let all: std::collections::HashSet<&String> = s.shards.iter().flat_map(|x| x.wanted.iter()).collect(); assert_eq!(all.len(), 345);
        // same set again: nothing moves
        assert_eq!(s.sync_to(&t), (0, 0, 0));
    }
    #[test]
    fn up_to_300_stays_on_one_connection() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(195));
        assert_eq!((s.shards[0].wanted.len(), s.shards[1].wanted.len(), s.n_active()), (195, 0, 1));
        assert!(!s.active(1));
    }
    #[test]
    fn caps_hold_and_extra_tickers_are_refused() {
        let mut s = KFeedSet::new(300, 2);
        assert_eq!(s.sync_to(&tks(650)), (600, 0, 50));
        let mut one = KFeedSet::new(300, 1);
        assert_eq!(one.sync_to(&tks(345)), (300, 0, 45));
    }
    #[test]
    fn drops_free_slots_and_keep_shards_sticky() {
        let mut s = KFeedSet::new(300, 2);
        let t = tks(345); s.sync_to(&t);
        let keep: Vec<String> = t.iter().filter(|x| x.as_str() != "KXBTCD-T0010").cloned().collect();
        assert_eq!(s.sync_to(&keep), (0, 1, 0));
        assert_eq!((s.shards[0].wanted.len(), s.shards[1].wanted.len()), (299, 45));
        let mut more = keep.clone(); more.push("KXBTCD-NEW".into());
        assert_eq!(s.sync_to(&more), (1, 0, 0));
        assert_eq!((s.shards[0].wanted.len(), s.shards[1].wanted.len()), (300, 45)); // the freed slot on shard 0 is reused
        assert!(s.shards[0].books.contains_key("KXBTCD-NEW"));
    }
    #[test]
    fn books_merge_across_shards() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(345));
        s.shards[0].on_connect(); s.shards[1].on_connect();
        s.shards[0].handle(snap("KXBTCD-T0005", 1, 1000).as_bytes(), 1010.0);
        s.shards[1].handle(snap("KXBTCD-T0320", 1, 1000).as_bytes(), 1012.0);
        for tk in ["KXBTCD-T0005", "KXBTCD-T0320"] {
            let b = s.book(tk).expect("book"); assert!(b.seq_ok);
            let v = s.view(tk, true, 1020.0); assert!(v.ok, "{} {}", tk, v.why); assert_eq!(v.px, Some(0.45)); assert_eq!(v.size, 4.0);
        }
        assert!(s.book("KXBTCD-T0100").map_or(true, |b| !b.seq_ok)); // wanted but no snapshot yet
        assert!(s.book("NOPE").is_none());
        let j = s.status_json(1020.0);
        assert_eq!(j["books_ok"], 2); assert_eq!(j["wanted"], 345); assert_eq!(j["conns"][0]["wanted"], 300); assert_eq!(j["conns"][1]["wanted"], 45);
    }
    #[test]
    fn one_shard_disconnect_or_silence_trips_the_gate() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(345));
        s.shards[0].on_connect(); s.shards[1].on_connect();
        s.shards[0].handle(snap("KXBTCD-T0005", 1, 1000).as_bytes(), 1010.0);
        s.shards[1].handle(snap("KXBTCD-T0320", 1, 1000).as_bytes(), 1010.0);
        assert!(s.health(1020.0).0);
        s.shards[1].on_disconnect();
        assert_eq!(s.health(1020.0), (false, "kalshi feed disconnected"));
        assert!(s.view("KXBTCD-T0005", true, 1020.0).ok);        // a shard-0 ticker still reads fine
        assert!(!s.view("KXBTCD-T0320", true, 1020.0).ok);       // the dead shard's ticker does not
        s.shards[1].on_connect();
        s.shards[1].handle(snap("KXBTCD-T0320", 1, 1000).as_bytes(), 1500.0);
        s.shards[0].handle(snap("KXBTCD-T0005", 2, 1000).as_bytes(), 1500.0);
        assert!(s.health(1600.0).0);
        // silence on shard 0 only
        s.shards[1].handle(snap("KXBTCD-T0320", 2, 20000).as_bytes(), 20000.0);
        assert_eq!(s.health(20001.0), (false, "kalshi feed silent"));
        assert_eq!(s.status_json(20001.0)["connected"], true);
    }
    #[test]
    fn inactive_second_shard_does_not_gate() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(10));
        s.shards[0].on_connect();
        s.shards[0].handle(snap("KXBTCD-T0001", 1, 1000).as_bytes(), 1010.0);
        assert!(s.health(1020.0).0);
        assert_eq!(s.status_json(1020.0)["connected"], true);
    }
    #[test]
    fn sequence_gap_on_one_shard_only_blocks_that_shards_books() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(345));
        s.shards[0].on_connect(); s.shards[1].on_connect();
        s.shards[0].handle(snap("KXBTCD-T0005", 1, 1000).as_bytes(), 1010.0);
        s.shards[1].handle(snap("KXBTCD-T0320", 1, 1000).as_bytes(), 1010.0);
        let d = br#"{"type":"orderbook_delta","sid":1,"seq":9,"msg":{"market_ticker":"KXBTCD-T0320","price_dollars":"0.55","delta_fp":"1","side":"no","sending_ts_ms":1100}}"#;
        assert!(matches!(s.shards[1].handle(d, 1110.0), Handled::Gap));
        assert!(s.view("KXBTCD-T0005", true, 1120.0).ok);
        assert!(!s.view("KXBTCD-T0320", true, 1120.0).ok);
        assert!(s.shards[1].need_resnap && !s.shards[0].need_resnap);
    }
    #[test]
    fn each_shard_makes_its_own_subscribe_on_connect() {
        let mut s = KFeedSet::new(300, 2);
        s.sync_to(&tks(345));
        let mut id = 0u64;
        s.shards[0].on_connect(); let m0 = s.shards[0].take_cmds(&mut id);
        s.shards[1].on_connect(); let m1 = s.shards[1].take_cmds(&mut id);
        assert_eq!((m0.len(), m1.len()), (1, 1));
        assert!(m0[0].contains("\"subscribe\"") && m0[0].contains("KXBTCD-T0299") && !m0[0].contains("KXBTCD-T0300"));
        assert!(m1[0].contains("\"subscribe\"") && m1[0].contains("KXBTCD-T0300") && m1[0].contains("KXBTCD-T0344") && !m1[0].contains("KXBTCD-T0299"));
    }
}
