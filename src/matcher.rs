//! Pair matcher, port of the logger's core.py (leg_ask / eval_match / best_pairs / pair_ids), run in-process on the
//! venue books so the trader decides on its own feeds. Matches come from the logger's stream-matches.json (read-only).
use crate::fees::Venue;
use crate::kbook::KBooks;
use crate::pmbook::PmBooks;
use crate::row::{Interner, Leg, Row};
use crate::tm::{self, Ts};
use rustc_hash::FxHashMap;

pub const FEE_APP_PM: f64 = 0.11;
pub const FEE_APP_KALSHI: f64 = 0.07;

#[derive(Clone, Debug)]
pub struct MLeg { pub venue: Venue, pub disp: String, pub slug: Option<String>, pub tk: Option<String>, pub otk: Option<String>, pub long: bool, pub yes: bool }
#[derive(Clone, Debug)]
pub struct Match { pub id: String, pub kind: String, pub category: String, pub event: String, pub start_utc: Option<Ts>, pub legs: Vec<(Venue, [MLeg; 2])> }

pub fn valid_px(p: Option<f64>) -> bool { matches!(p, Some(x) if 0.0 < x && x < 1.0) }

pub fn parse_matches(doc: &serde_json::Value) -> Vec<Match> {
    let mut out = vec![];
    for m in doc.get("matches").and_then(|x| x.as_array()).into_iter().flatten() {
        let s = |k: &str| m.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let mut legs = vec![];
        if let Some(lo) = m.get("legs").and_then(|x| x.as_object()) {
            for (v, arr) in lo {
                let venue = Venue::parse(v);
                if venue == Venue::Other { continue; }
                let a = match arr.as_array() { Some(a) if a.len() >= 2 => a, _ => continue };
                let ml = |l: &serde_json::Value| MLeg {
                    venue, disp: l.get("disp").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    slug: l.get("slug").and_then(|x| x.as_str()).map(String::from), tk: l.get("tk").and_then(|x| x.as_str()).map(String::from),
                    otk: l.get("otk").and_then(|x| x.as_str()).map(String::from),
                    long: l.get("long").and_then(|x| x.as_bool()).unwrap_or(true), yes: l.get("yes").and_then(|x| x.as_bool()).unwrap_or(true) };
                legs.push((venue, [ml(&a[0]), ml(&a[1])]));
            }
        }
        legs.sort_by_key(|x| x.0.as_str());
        out.push(Match { id: s("id"), kind: s("kind"), category: s("category"), event: s("event"), start_utc: m.get("start_utc").and_then(|x| x.as_str()).and_then(tm::parse_iso_utc), legs });
    }
    out
}

/// best ask (and size) to BUY the outcome this leg names (core.leg_ask)
pub fn leg_ask<K: KBooks + ?Sized>(l: &MLeg, k: &K, p: &PmBooks) -> (Option<f64>, Option<f64>) {
    match l.venue {
        Venue::Pm => {
            let b = match l.slug.as_ref().and_then(|s| p.tops.get(s)) { Some(b) => b, None => return (None, None) };
            let (a, s) = if l.long { (b.ba, b.bas) } else { (b.bb.map(|x| crate::pyfmt::round(1.0 - x, 4)), b.bbs) };
            if valid_px(a) { (a, s) } else { (None, None) }
        }
        Venue::Kalshi => {
            let x = l.tk.as_ref().and_then(|t| k.book(t)).filter(|b| b.seq_ok);
            let (mut best, mut size) = (None, None);
            if let Some(otk) = &l.otk {
                if let Some(ya) = x.and_then(|b| b.ask(true)) { if valid_px(Some(ya.0)) { best = Some(ya.0); size = Some(ya.1); } }
                if let Some(yb) = k.book(otk).filter(|b| b.seq_ok).and_then(|b| b.best_bid(true)) {
                    if valid_px(Some(yb.0)) { let a2 = crate::pyfmt::round(1.0 - yb.0, 4); if best.map_or(true, |b| a2 < b) { best = Some(a2); size = Some(yb.1); } }
                }
            } else {
                let x = match x { Some(x) => x, None => return (None, None) };
                let q = x.ask(l.yes);
                if let Some(q) = q { if valid_px(Some(q.0)) { best = Some(q.0); size = Some(q.1); } }
            }
            (best, size)
        }
        Venue::Other => (None, None),
    }
}

fn fee_app(v: Venue) -> f64 { if v == Venue::Pm { FEE_APP_PM } else { FEE_APP_KALSHI } }
fn cost(p: f64, r: f64) -> f64 { p + r * p * (1.0 - p) }

pub struct Best { pub vx: Venue, pub ia: usize, pub vy: Venue, pub pa: f64, pub sa: Option<f64>, pub pb: f64, pub sb: Option<f64>, pub app: f64 }

/// eval_match + best_pairs(app): cheapest opposite-side pair across venues by the logger's "app" fees.
pub fn best_app<K: KBooks + ?Sized>(m: &Match, k: &K, p: &PmBooks) -> Option<Best> {
    let mut best: Option<Best> = None;
    for (vx, lx) in &m.legs {
        for (vy, ly) in &m.legs {
            if vx == vy { continue; }
            let (la, lb) = (&lx[0], &ly[1]);
            let (pa, sa) = leg_ask(la, k, p);
            let (pb, sb) = leg_ask(lb, k, p);
            let (pa, pb) = match (pa, pb) { (Some(a), Some(b)) => (a, b), _ => continue };
            let app = cost(pa, fee_app(*vx)) + cost(pb, fee_app(*vy));
            if best.as_ref().map_or(true, |b| app < b.app) { best = Some(Best { vx: *vx, ia: 0, vy: *vy, pa, sa, pb, sb, app }); }
        }
    }
    best
}

fn leg_market_id<K: KBooks + ?Sized>(l: &MLeg, k: &K) -> String {
    match l.venue {
        Venue::Pm => l.slug.clone().unwrap_or_default(),
        Venue::Kalshi => {
            let tk = l.tk.clone().unwrap_or_default();
            if let Some(otk) = &l.otk {
                let best = k.book(&tk).and_then(|b| b.ask(true)).map(|x| x.0).filter(|x| valid_px(Some(*x)));
                if let Some(yb) = k.book(otk).and_then(|b| b.best_bid(true)) {
                    if valid_px(Some(yb.0)) { let a2 = crate::pyfmt::round(1.0 - yb.0, 4); if best.map_or(true, |b| a2 < b) { return otk.clone(); } }
                }
            }
            tk
        }
        _ => String::new(),
    }
}

pub type Sig = (Venue, String, i64, Venue, String, i64, i64, i64);

pub struct Matcher {
    pub matches: Vec<Match>,
    pub index: FxHashMap<(Venue, String), Vec<usize>>,
    /// last row signature per match position (Vec, not a map: the hot path indexes it)
    pub last_sig: Vec<Option<Sig>>,
    /// true: emit a row on every top-of-book change of the best pair (incl. size); false: logger parity (price/side changes only)
    pub row_on_size_change: bool,
    /// match id -> position (built with the matcher, off-thread for discovery swaps)
    pub ids: FxHashMap<String, usize>,
}

impl Matcher {
    pub fn new(matches: Vec<Match>, categories: &[String]) -> Matcher {
        let matches: Vec<Match> = matches.into_iter().filter(|m| categories.iter().any(|c| c == &m.category)).collect();
        let mut index: FxHashMap<(Venue, String), Vec<usize>> = FxHashMap::default();
        for (i, m) in matches.iter().enumerate() {
            for (v, legs) in &m.legs { for l in legs {
                let mut keys = vec![];
                match v { Venue::Pm => if let Some(s) = &l.slug { keys.push(s.clone()) }, Venue::Kalshi => { if let Some(t) = &l.tk { keys.push(t.clone()) } if let Some(o) = &l.otk { keys.push(o.clone()) } }, _ => {} }
                for k in keys { let e = index.entry((*v, k)).or_default(); if !e.contains(&i) { e.push(i); } }
            } }
        }
        let ids: FxHashMap<String, usize> = matches.iter().enumerate().map(|(i, m)| (m.id.clone(), i)).collect();
        let last_sig = vec![None; matches.len()];
        Matcher { matches, index, last_sig, row_on_size_change: true, ids }
    }
    /// Swap in a new match list (discovery reload) keeping each surviving match's last row signature by id, so an
    /// unchanged market does not re-emit a row (logger: last-row state is keyed by match id across reloads).
    pub fn replace(&mut self, matches: Vec<Match>, categories: &[String]) {
        let mut old: FxHashMap<String, Sig> = FxHashMap::default();
        for (i, sig) in self.last_sig.iter_mut().enumerate() { if let (Some(m), Some(s)) = (self.matches.get(i), sig.take()) { old.insert(m.id.clone(), s); } }
        let mut n = Matcher::new(matches, categories);
        for (i, m) in n.matches.iter().enumerate() { if let Some(sig) = old.remove(&m.id) { n.last_sig[i] = Some(sig); } }
        n.row_on_size_change = self.row_on_size_change;
        *self = n;
    }
    /// Take a matcher prebuilt off-thread (discovery Swap): only the row-dedup state moves over, keyed by match id.
    /// Returns the old one so the caller can free it on another thread.
    pub fn adopt(&mut self, mut n: Matcher) -> Matcher {
        // fallback without a precomputed remap: by id through n.ids (built off-thread)
        for (i, sig) in self.last_sig.iter_mut().enumerate() {
            if sig.is_none() { continue; }
            if let Some(&j) = self.matches.get(i).and_then(|m| n.ids.get(&m.id)) { n.last_sig[j] = sig.take(); }
        }
        n.row_on_size_change = self.row_on_size_change;
        std::mem::replace(self, n)
    }
    /// remap[j] = position in THIS matcher of new match j (u32::MAX: new). Computed by the discovery thread; the trading
    /// thread only moves Option<Sig> slots (no hashing, no allocation).
    pub fn adopt_remap(&mut self, mut n: Matcher, remap: &[u32]) -> Matcher {
        for (j, &i) in remap.iter().enumerate() {
            if i != u32::MAX { if let (Some(dst), Some(src)) = (n.last_sig.get_mut(j), self.last_sig.get_mut(i as usize)) { *dst = src.take(); } }
        }
        n.row_on_size_change = self.row_on_size_change;
        std::mem::replace(self, n)
    }
    pub fn kalshi_tickers(&self) -> Vec<String> { self.index.keys().filter(|k| k.0 == Venue::Kalshi).map(|k| k.1.clone()).collect() }
    pub fn pm_slugs(&self) -> Vec<String> { self.index.keys().filter(|k| k.0 == Venue::Pm).map(|k| k.1.clone()).collect() }

    /// Book for (venue, id) changed at now_et: rows for every affected active match whose best pair changed.
    pub fn on_book(&mut self, v: Venue, id: &str, now_et: Ts, now_utc: Ts, k: &(impl KBooks + ?Sized), p: &PmBooks, strs: &mut Interner, vts: Option<Ts>) -> Vec<Row> {
        let mut out = vec![];
        let ids = match self.index.get(&(v, id.to_string())) { Some(x) => x.clone(), None => return out };
        for i in ids {
            let m = &self.matches[i];
            if let Some(st) = m.start_utc { let lead = if m.kind == "ns" { 2 * 60 * tm::SEC } else { 0 }; if st <= now_utc + lead { continue; } }
            let b = match best_app(m, k, p) { Some(b) => b, None => continue };
            let lx = &m.legs.iter().find(|x| x.0 == b.vx).unwrap().1[0];
            let ly = &m.legs.iter().find(|x| x.0 == b.vy).unwrap().1[1];
            let q = |x: f64| (x * 10000.0).round() as i64;
            let sz = |x: Option<f64>| if self.row_on_size_change { x.map(|s| (s * 100.0).round() as i64).unwrap_or(-1) } else { 0 };
            let sig = (b.vx, lx.disp.clone(), q(b.pa), b.vy, ly.disp.clone(), q(b.pb), sz(b.sa), sz(b.sb));
            if self.last_sig[i].as_ref() == Some(&sig) { continue; }
            self.last_sig[i] = Some(sig);
            let (mut ik, mut ip) = (None, None);
            for l in [lx, ly] { match l.venue { Venue::Kalshi if ik.is_none() => ik = Some(leg_market_id(l, k)), Venue::Pm if ip.is_none() => ip = Some(leg_market_id(l, k)), _ => {} } }
            let start = m.start_utc.map(tm::utc_to_et);
            // logger rounds start to whole seconds in its CSV
            let start = start.map(|s| s - s.rem_euclid(tm::SEC));
            let mid = strs.id(&m.id);
            out.push(Row {
                t: now_et, category: strs.id(&m.category), event: strs.id(&m.event), start,
                a: Leg { venue: b.vx, side: strs.id(&lx.disp), px: Some(crate::pyfmt::round(b.pa, 4)), size: b.sa },
                b: Leg { venue: b.vy, side: strs.id(&ly.disp), px: Some(crate::pyfmt::round(b.pb, 4)), size: b.sb },
                m: mid, ids_kalshi: ik.filter(|s| !s.is_empty()).map(|s| strs.id(&s)), ids_pm: ip.filter(|s| !s.is_empty()).map(|s| strs.id(&s)), venue_ts: vts,
            });
            let _ = b.ia;
        }
        out
    }
}

#[cfg(test)]
mod t {
    use super::*;
    use crate::kbook::KFeed;
    #[test]
    fn best_pair_from_books() {
        let doc: serde_json::Value = serde_json::from_str(r#"{"matches":[{"id":"m1","kind":"ns","category":"crypto","event":"BTC above 100k 5pm","start_utc":"2026-12-14T22:00:00Z",
          "legs":{"kalshi":[{"venue":"kalshi","disp":"Yes BTC >= 100000","tk":"KXBTCD-X","yes":true},{"venue":"kalshi","disp":"No BTC >= 100000","tk":"KXBTCD-X","yes":false}],
                  "pm":[{"venue":"pm","disp":"Yes BTC >= 100000","slug":"btc-above-100000","long":true},{"venue":"pm","disp":"No BTC >= 100000","slug":"btc-above-100000","long":false}]}}]}"#).unwrap();
        let mut mt = Matcher::new(parse_matches(&doc), &["crypto".to_string()]);
        let mut k = KFeed::new(10); k.want("KXBTCD-X"); k.on_connect();
        k.handle(br#"{"type":"orderbook_snapshot","seq":1,"msg":{"market_ticker":"KXBTCD-X","yes_dollars_fp":[["0.40","10"]],"no_dollars_fp":[["0.55","4"]],"sending_ts_ms":1}}"#, 2.0);
        let mut p = PmBooks::default();
        p.handle(br#"{"marketData":{"marketSlug":"btc-above-100000","bids":[{"px":{"value":"0.50"},"qty":"7"}],"offers":[{"px":{"value":"0.52"},"qty":"6"}]}}"#, 3.0);
        let mut strs = Interner::default();
        let now_utc = tm::parse_iso_utc("2026-12-14T21:00:00Z").unwrap();
        let rows = mt.on_book(Venue::Pm, "btc-above-100000", tm::utc_to_et(now_utc), now_utc, &k, &p, &mut strs, None);
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        // candidates: kalshi Yes 0.45 + pm No 0.50 vs pm Yes 0.52 + kalshi No 0.60 -> first is cheaper
        assert_eq!((r.a.venue, r.a.px, r.a.size), (Venue::Kalshi, Some(0.45), Some(4.0)));
        assert_eq!((r.b.venue, r.b.px, r.b.size), (Venue::Pm, Some(0.5), Some(7.0)));
        assert_eq!(strs.s(r.ids_kalshi.unwrap()), "KXBTCD-X");
        assert_eq!(tm::fmt_s(r.start.unwrap()), "2026-12-14 17:00:00");
        // same books -> no new row
        assert!(mt.on_book(Venue::Pm, "btc-above-100000", tm::utc_to_et(now_utc), now_utc, &k, &p, &mut strs, None).is_empty());
    }
}
