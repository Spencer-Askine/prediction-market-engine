//! A stream row (one best-pair observation). Replay builds them from the logger CSV; live builds them
//! in-process from the venue books (matcher.rs), never from the CSV.
use crate::fees::Venue;
use crate::tm::Ts;

#[derive(Clone, Debug)]
pub struct Leg { pub venue: Venue, pub side: u32, pub px: Option<f64>, pub size: Option<f64> }

#[derive(Clone, Debug)]
pub struct Row {
    pub t: Ts,
    pub category: u32,
    pub event: u32,
    pub start: Option<Ts>,
    pub a: Leg,
    pub b: Leg,
    pub m: u32,           // interned match id
    pub ids_kalshi: Option<u32>,
    pub ids_pm: Option<u32>,
    pub venue_ts: Option<Ts>,
}

impl Row {
    /// sim.Row.leg
    #[inline]
    pub fn leg(&self, v: Venue, side: u32) -> Option<(Option<f64>, Option<f64>)> {
        if self.a.venue == v && self.a.side == side { return Some((self.a.px, self.a.size)); }
        if self.b.venue == v && self.b.side == side { return Some((self.b.px, self.b.size)); }
        None
    }
}

/// String interner (match ids, sides, events, tickers) so the hot path hashes u32s, not strings.
#[derive(Default, Debug)]
pub struct Interner { map: rustc_hash::FxHashMap<String, u32>, pub strs: Vec<String> }
impl Interner {
    pub fn id(&mut self, s: &str) -> u32 {
        if let Some(&i) = self.map.get(s) { return i; }
        let i = self.strs.len() as u32;
        self.strs.push(s.to_string());
        self.map.insert(s.to_string(), i);
        i
    }
    pub fn get(&self, s: &str) -> Option<u32> { self.map.get(s).copied() }
    pub fn s(&self, i: u32) -> &str { &self.strs[i as usize] }
}
