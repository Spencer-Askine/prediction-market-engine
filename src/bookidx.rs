//! Read-only top-of-book index from the logger's book-*.csv (port of bookq.BookIndex, pt129).
//! Used by replay/paper only: book_fill (leg no longer in the stream row), the kfeed gate in paper
//! (Kalshi by Kalshi's own timestamps) and the realistic Kalshi fill model.
use crate::fees::Venue;
use crate::row::Interner;
use crate::tm::{self, Ts};
use rustc_hash::FxHashMap;
use std::cell::RefCell;
use std::io::BufRead;
use std::sync::LazyLock;

pub type Top = (Option<f64>, Option<f64>, Option<f64>, Option<f64>); // bb, ba, bbs, bas

#[derive(Default)]
pub struct BookIndex {
    pub cat: String,
    pub series: FxHashMap<(Venue, u32), (Vec<Ts>, Vec<Top>)>,
    pub by_event: FxHashMap<(Venue, u32), Vec<u32>>,
    pub by_start: FxHashMap<(Venue, u32), Vec<u32>>,
    resolved: RefCell<FxHashMap<(u32, Venue, u32), Option<u32>>>,
    pub rows: u64,
    pub keep_venue: bool,
    pub vseries: FxHashMap<u32, (Vec<Ts>, Vec<Top>)>,
    pub kconn: (Vec<Ts>, Vec<Ts>),
}

fn fl(x: &str) -> Option<f64> { if x.is_empty() { None } else { x.trim().parse().ok() } }

fn ins(ts: &mut Vec<Ts>, v: &mut Vec<Top>, t: Ts, top: Top) {
    if !ts.is_empty() && t < *ts.last().unwrap() { let i = ts.partition_point(|&x| x <= t); ts.insert(i, t); v.insert(i, top); } else { ts.push(t); v.push(top); }
}

const ASSETS: [&str; 11] = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype", "ada", "ltc", "avax", "link"];

fn side_strike(side: &str) -> Option<f64> {
    // last number like 1,234.5 in the side text
    static RE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"\d[\d,]*(?:\.\d+)?").unwrap());
    RE.find_iter(side).last().and_then(|m| m.as_str().replace(',', "").parse().ok())
}
fn side_asset(side: &str) -> Option<&'static str> {
    let s = side.to_lowercase();
    static RES: LazyLock<Vec<regex::Regex>> = LazyLock::new(|| ASSETS.iter().map(|a| regex::Regex::new(&format!(r"\b{}\b", a)).unwrap()).collect());
    for (a, re) in ASSETS.iter().zip(RES.iter()) { if re.is_match(&s) { return Some(a); } }
    None
}
fn market_strike(v: Venue, m: &str) -> Option<f64> {
    static RK: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"-T(\d+(?:\.\d+)?)$").unwrap());
    static RP: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"-(\d+(?:\.\d+)?)$").unwrap());
    let re: &regex::Regex = if v == Venue::Kalshi { &RK } else { &RP };
    re.captures(m).and_then(|c| c[1].parse().ok())
}
fn market_asset(v: Venue, m: &str) -> Option<&'static str> {
    let s = m.to_lowercase();
    for a in ASSETS {
        if v == Venue::Kalshi { if s.starts_with(&format!("kx{}", a)) { return Some(a); } } else if s.contains(&format!("-{}-", a)) { return Some(a); }
    }
    None
}

impl BookIndex {
    pub fn new(category: &str) -> BookIndex { BookIndex { cat: category.to_string(), ..Default::default() } }

    pub fn add_fields(&mut self, f: &[&str], strs: &mut Interner) {
        if f.len() < 14 || f[5] != self.cat || (f[3] != "kalshi" && f[3] != "pm") { return; }
        let t = match tm::parse_ts(f[0]) { Some(t) => t, None => return };
        let v = Venue::parse(f[3]);
        let mk = strs.id(f[4]);
        let key = (v, mk);
        if !self.series.contains_key(&key) {
            self.series.insert(key, (vec![], vec![]));
            let e = strs.id(f[6]); let st = strs.id(f[7]);
            let be = self.by_event.entry((v, e)).or_default(); if !be.contains(&mk) { be.push(mk); }
            let bs = self.by_start.entry((v, st)).or_default(); if !bs.contains(&mk) { bs.push(mk); }
        }
        let top = (fl(f[8]), fl(f[9]), fl(f[12]), fl(f[13]));
        let s = self.series.get_mut(&key).unwrap();
        ins(&mut s.0, &mut s.1, t, top);
        if self.keep_venue && v == Venue::Kalshi {
            if let Some(vt) = if f[1].is_empty() { None } else { tm::parse_ts(f[1]) } {
                let vs = self.vseries.entry(mk).or_default();
                ins(&mut vs.0, &mut vs.1, vt, top);
                let kc = &mut self.kconn;
                if !kc.0.is_empty() && t < *kc.0.last().unwrap() { let i = kc.0.partition_point(|&x| x <= t); kc.0.insert(i, t); kc.1.insert(i, vt); } else { kc.0.push(t); kc.1.push(vt); }
            }
        }
        self.rows += 1;
    }

    pub fn load<R: BufRead>(&mut self, rd: R, strs: &mut Interner) -> std::io::Result<u64> {
        let pre = format!(",{},", self.cat);
        let mut first = true;
        let mut rdr = csv::ReaderBuilder::new().has_headers(false).flexible(true).from_reader(rd);
        let mut rec = csv::StringRecord::new();
        let n0 = self.rows;
        // csv crate cannot prefilter raw bytes cheaply; use ByteRecord + contains check on the joined line.
        while rdr.read_record(&mut rec).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))? {
            if first { first = false; continue; }
            let f: Vec<&str> = rec.iter().collect();
            if f.len() > 5 && format!(",{},", f[5]) != pre { continue; }
            self.add_fields(&f, strs);
        }
        Ok(self.rows - n0)
    }

    pub fn top_at(&self, v: Venue, mk: u32, t: Ts) -> Option<(Ts, Top)> {
        let s = self.series.get(&(v, mk))?;
        let i = s.0.partition_point(|&x| x <= t);
        if i == 0 { return None; }
        Some((s.0[i - 1], s.1[i - 1]))
    }

    /// bookq.resolve: exact id when the stream carried one, else the unique matching market.
    pub fn resolve(&self, strs: &Interner, m: u32, v: Venue, side: u32, event: u32, ik: Option<u32>, ip: Option<u32>, start: Option<&str>) -> Option<u32> {
        let k = (m, v, side);
        if let Some(x) = self.resolved.borrow().get(&k) { return *x; }
        let mut mk = match v { Venue::Kalshi => ik, Venue::Pm => ip, _ => None };
        if mk.is_none() {
            let sd = strs.s(side);
            let (x, a) = (side_strike(sd), side_asset(sd));
            let mut cands = vec![];
            if let Some(x) = x {
                let pool: Vec<u32> = if v == Venue::Kalshi {
                    start.and_then(|s| strs.get(s)).and_then(|s| self.by_start.get(&(v, s))).cloned().unwrap_or_default()
                } else if event != u32::MAX { self.by_event.get(&(v, event)).cloned().unwrap_or_default() } else { vec![] };
                for mm in pool {
                    let ms = strs.s(mm);
                    if v == Venue::Kalshi && !(a.map_or(false, |a| ms.to_uppercase().starts_with(&format!("KX{}D-", a.to_uppercase())))) { continue; }
                    if v == Venue::Pm && !ms.contains("-above-") { continue; }
                    let s = match market_strike(v, ms) { Some(s) => s, None => continue };
                    if (s - x).abs() > 0.02f64.max(1e-6 * x) { continue; }
                    let ma = market_asset(v, ms);
                    if let (Some(a), Some(ma)) = (a, ma) { if a != ma { continue; } }
                    cands.push(mm);
                }
            }
            mk = if cands.len() == 1 { Some(cands[0]) } else { None };
            if mk.is_none() { return None; }
        }
        self.resolved.borrow_mut().insert(k, mk);
        mk
    }

    pub fn quote(&self, strs: &Interner, m: u32, v: Venue, side: u32, event: u32, ik: Option<u32>, ip: Option<u32>, t: Ts, start: Option<&str>) -> Option<(f64, f64, Ts)> {
        let mk = self.resolve(strs, m, v, side, event, ik, ip, start)?;
        let (bt, (bb, ba, bbs, bas)) = self.top_at(v, mk, t)?;
        if strs.s(side).starts_with("No ") { let bb = bb?; return Some((crate::pyfmt::round(1.0 - bb, 4), bbs.unwrap_or(0.0), bt)); }
        let ba = ba?;
        Some((crate::pyfmt::round(ba, 4), bas.unwrap_or(0.0), bt))
    }

    pub fn kalshi_at_venue(&self, mk: u32, no_side: bool, tv: Ts) -> Option<(f64, f64, Ts)> {
        let v = self.vseries.get(&mk)?;
        let i = v.0.partition_point(|&x| x <= tv);
        if i == 0 { return None; }
        let (bb, ba, bbs, bas) = v.1[i - 1];
        if no_side { bb.map(|bb| (crate::pyfmt::round(1.0 - bb, 4), bbs.unwrap_or(0.0), v.0[i - 1])) } else { ba.map(|ba| (crate::pyfmt::round(ba, 4), bas.unwrap_or(0.0), v.0[i - 1])) }
    }

    /// (age_s, lag_s) of the Kalshi data known at our time t.
    pub fn kalshi_conn(&self, t: Ts) -> Option<(f64, f64)> {
        let kc = &self.kconn;
        let i = kc.0.partition_point(|&x| x <= t);
        if i == 0 { return None; }
        let i = i - 1;
        let j = i.saturating_sub(200);
        let vmax = *kc.1[j..=i].iter().max().unwrap();
        Some((tm::secs(t - vmax), tm::secs(kc.0[i] - kc.1[i])))
    }
}
