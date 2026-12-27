//! Mid-run market discovery (go-live blocker, Dec 14): pmr picks up newly listed markets while running, from the SAME
//! source the Python stack uses: the logger's state\stream-matches.json. The logger (pm_stream.py export_loop) runs the
//! match builder (pm-shadow.ps1 -ExportMatches) every 300 s and reloads the file by mtime every 2 s; pmr does the same
//! mtime check every 2 s. pmr makes NO REST call for discovery (no new Polymarket US or Kalshi requests): the matching
//! rules are the logger's because the matches ARE the logger's output.
//!
//! Off the hot path: a plain OS thread stats/reads/parses the file and hands the parsed matches over a channel; the
//! main loop picks them up with a non-blocking try_recv in its 5 ms tick (never inside a frame handler), swaps the
//! matcher, and queues WS subscription changes:
//!   Kalshi: update_subscription add_markets / delete_markets on the one existing subscription, capped at 300 tickers.
//!   PM US: the logger's pmshard slot scheme (<= 10 subscriptions x <= 100 slugs per connection, stable "s<n>" ids):
//!     removed slugs -> unsubscribe that slot and resubscribe its rest; new slugs -> top up a part-full slot
//!     (unsubscribe + resubscribe) or a new slot; a new connection only when every open one is up, at most ONE per
//!     replan, never after a "max subscriptions" rejection, and nothing new at all during the 600 s rejection window.
//! Expired markets are dropped: a match stays live until start_utc + 60 s (the matcher stops trading it earlier:
//! 2 min before start for kind "ns", at start otherwise), and a match that left the file is kept 120 s so an open
//! attempt can finish its hedge/unwind on live books.
use crate::matcher::{parse_matches, Match};
use crate::tm::Ts;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc;
use std::time::{Duration, SystemTime};

pub const WATCH_EVERY_MS: u64 = 2000;
pub const DROP_AFTER_START_US: Ts = 60_000_000;
pub const GONE_GRACE_US: Ts = 120_000_000;
pub const PM_SUBS_PER_CONN: usize = 10;
pub const PM_PER_SUB: usize = 100;
pub const PM_MAX_CONN: usize = 8;
pub const PM_REJECT_WAIT_MS: f64 = 600_000.0;

pub struct Loaded { pub mtime: SystemTime, pub matches: Vec<Match> }

/// One mtime check (logger load_matches): None when unchanged, missing, or not valid JSON yet (a half-written file is
/// retried on the next poll because its mtime is not recorded).
pub fn poll_once(path: &str, last: &mut Option<SystemTime>) -> Option<Loaded> {
    let mt = std::fs::metadata(path).ok()?.modified().ok()?;
    if Some(mt) == *last { return None; }
    let txt = std::fs::read(path).ok()?;
    let doc: serde_json::Value = serde_json::from_slice(&txt).ok()?;
    *last = Some(mt);
    Some(Loaded { mtime: mt, matches: parse_matches(&doc) })
}

/// The watcher thread. No network, no writes.
pub fn spawn_watcher(path: String, first_mtime: Option<SystemTime>) -> mpsc::Receiver<Loaded> {
    let (tx, rx) = mpsc::channel();
    std::thread::Builder::new().name("matches-watch".into()).spawn(move || {
        let mut last = first_mtime;
        loop {
            std::thread::sleep(Duration::from_millis(WATCH_EVERY_MS));
            if let Some(l) = poll_once(&path, &mut last) { if tx.send(l).is_err() { return; } }
        }
    }).expect("spawn matches watcher");
    rx
}

/// Which matches are live now: the current file (in file order) plus recently removed ones, minus expired.
#[derive(Default)]
pub struct Universe { cur: Vec<Match>, gone: BTreeMap<String, (Match, Ts)>, pub loads: u64 }

pub fn expired(m: &Match, now_utc: Ts) -> bool { m.start_utc.is_some_and(|s| now_utc >= s + DROP_AFTER_START_US) }

impl Universe {
    pub fn load(&mut self, ms: Vec<Match>, now_utc: Ts) {
        let ids: BTreeSet<&str> = ms.iter().map(|m| m.id.as_str()).collect();
        for m in self.cur.drain(..) { if !ids.contains(m.id.as_str()) { self.gone.insert(m.id.clone(), (m, now_utc)); } }
        for id in &ids { self.gone.remove(*id); }
        self.cur = ms;
        self.loads += 1;
    }
    pub fn live(&mut self, now_utc: Ts) -> Vec<Match> {
        self.gone.retain(|_, (m, t)| now_utc - *t < GONE_GRACE_US && !expired(m, now_utc));
        let mut out: Vec<Match> = self.cur.iter().filter(|m| !expired(m, now_utc)).cloned().collect();
        out.extend(self.gone.values().map(|x| x.0.clone()));
        out
    }
    pub fn live_ids(&mut self, now_utc: Ts) -> Vec<String> { self.live(now_utc).into_iter().map(|m| m.id).collect() }
}

// ------------------------------------------------------------------ PM US subscription planner (pmshard port)

#[derive(Clone, Debug)]
pub struct PmSlot { pub rid: u64, pub slugs: BTreeSet<String> }
#[derive(Clone, Debug, Default)]
pub struct PmShard { pub slots: Vec<PmSlot> }
#[derive(Debug, PartialEq)]
pub enum PmCmd { Send(usize, String), Open(usize) }

/// What the planner may do right now (from the live connection state).
#[derive(Clone, Copy, Debug)]
pub struct PmGate { pub ramp_stopped: bool, pub rejected: bool }

/// PM subscription work prepared off the trading thread: WS messages in order, plus each touched shard's full
/// (re)connect subscription list after them. The trading thread applies it in O(messages) with no serialization.
#[derive(Default, Debug)]
pub struct PmPrebuilt { pub cmds: Vec<PmCmd>, pub connect: Vec<(usize, std::sync::Arc<Vec<String>>)>, pub overflow: usize, pub sent: u64, pub assigned: usize }
impl PmPrebuilt { pub fn is_empty(&self) -> bool { self.cmds.is_empty() } }

/// PM connection state readable from any thread (written by the connection tasks on the trading thread).
pub struct PmShared { connected: Vec<std::sync::atomic::AtomicBool>, ramp_stopped: std::sync::atomic::AtomicBool, rejected_until_ms: std::sync::atomic::AtomicU64 }
impl Default for PmShared { fn default() -> Self { PmShared { connected: (0..PM_MAX_CONN).map(|_| Default::default()).collect(), ramp_stopped: Default::default(), rejected_until_ms: Default::default() } } }
impl PmShared {
    pub fn set_connected(&self, ci: usize, v: bool) { if let Some(c) = self.connected.get(ci) { c.store(v, std::sync::atomic::Ordering::Release); } }
    pub fn set_rejected(&self, until_ms: f64) { self.ramp_stopped.store(true, std::sync::atomic::Ordering::Release); self.rejected_until_ms.store(until_ms.to_bits(), std::sync::atomic::Ordering::Release); }
    pub fn view(&self, shards: usize, now_ms: f64) -> (Vec<bool>, PmGate) {
        let c = (0..shards).map(|i| self.connected.get(i).is_some_and(|x| x.load(std::sync::atomic::Ordering::Acquire))).collect();
        let ru = f64::from_bits(self.rejected_until_ms.load(std::sync::atomic::Ordering::Acquire));
        (c, PmGate { ramp_stopped: self.ramp_stopped.load(std::sync::atomic::Ordering::Acquire), rejected: now_ms < ru })
    }
}

#[derive(Default)]
pub struct PmPlanner { pub shards: Vec<PmShard>, pub rid_seq: u64, pub overflow: BTreeSet<String>, pub sent: u64, loc: rustc_hash::FxHashMap<String, (usize, u64)> }

pub fn sub_msg(rid: u64, slugs: &BTreeSet<String>) -> String {
    // hand-built (same bytes as serde_json for slug strings; slugs are [a-z0-9.-], escaped anyway): ~5x cheaper than json!
    let mut o = String::with_capacity(80 + slugs.iter().map(|x| x.len() + 3).sum::<usize>());
    o.push_str(r#"{"subscribe":{"request_id":"s"#); o.push_str(&rid.to_string()); o.push_str(r#"","subscription_type":1,"market_slugs":["#);
    for (i, x) in slugs.iter().enumerate() { if i > 0 { o.push(','); } o.push_str(&serde_json::to_string(x).unwrap_or_default()); }
    o.push_str("]}}");
    o
}
pub fn unsub_msg(rid: u64) -> String { serde_json::json!({"unsubscribe": {"request_id": format!("s{}", rid)}}).to_string() }

impl PmPlanner {
    pub fn assigned(&self) -> BTreeSet<String> { self.shards.iter().flat_map(|s| s.slots.iter().flat_map(|x| x.slugs.iter().cloned())).collect() }
    fn rid(&mut self) -> u64 { self.rid_seq += 1; self.rid_seq }
    fn free(sh: &PmShard) -> usize { sh.slots.iter().map(|s| PM_PER_SUB - s.slugs.len()).sum::<usize>() + (PM_SUBS_PER_CONN - sh.slots.len()) * PM_PER_SUB }
    /// The slot list a (re)connecting shard subscribes to.
    pub fn connect_msgs(&self, ci: usize) -> Vec<String> { self.shards.get(ci).map(|s| s.slots.iter().map(|x| sub_msg(x.rid, &x.slugs)).collect()).unwrap_or_default() }

    /// Diff the subscriptions toward want (full set; startup, tests). Mid-run swaps call apply() with the diff that the
    /// discovery thread already computed, so the trading thread never walks the whole slug set.
    pub fn replan(&mut self, want: &BTreeSet<String>, connected: &[bool], gate: PmGate) -> Vec<PmCmd> {
        let add: Vec<String> = want.iter().filter(|s| !self.loc.contains_key(*s) && !self.overflow.contains(*s)).cloned().collect();
        let mut del: Vec<String> = self.loc.keys().filter(|s| !want.contains(*s)).cloned().collect();
        del.extend(self.overflow.iter().filter(|s| !want.contains(*s)).cloned());
        self.apply(&add, &del, connected, gate)
    }
    /// Apply a slug diff. connected[i]: shard i is up (only up shards get messages; a shard that (re)connects subscribes
    /// its slots from the plan). Slugs that cannot be placed now wait in overflow and are retried on the next call.
    pub fn apply(&mut self, add: &[String], del: &[String], connected: &[bool], gate: PmGate) -> Vec<PmCmd> { self.apply_inner(add, del, connected, gate, false) }
    /// For the discovery thread, whose view of "connected" may be stale: emit messages for EVERY shard (a down shard's
    /// queue is drained when it reconnects, and it then subscribes from the connect snapshot shipped with these same
    /// commands), so a shard that just came up can never miss a change. connected[] still gates opening a connection.
    pub fn apply_all(&mut self, add: &[String], del: &[String], connected: &[bool], gate: PmGate) -> Vec<PmCmd> { self.apply_inner(add, del, connected, gate, true) }
    fn apply_inner(&mut self, add: &[String], del: &[String], connected: &[bool], gate: PmGate, send_all: bool) -> Vec<PmCmd> {
        let mut out = vec![];
        let isup = |ci: usize| connected.get(ci).copied().unwrap_or(false);
        let up = |ci: usize| send_all || isup(ci);
        // removals: unsubscribe the slot, resubscribe what is left under a new id
        let mut groups: BTreeMap<(usize, u64), Vec<String>> = BTreeMap::new();
        for d in del {
            self.overflow.remove(d);
            if let Some(&(ci, rid)) = self.loc.get(d) { groups.entry((ci, rid)).or_default().push(d.clone()); }
        }
        for ((ci, rid), rm) in groups {
            let Some(si) = self.shards[ci].slots.iter().position(|x| x.rid == rid) else { continue };
            if up(ci) { out.push(PmCmd::Send(ci, unsub_msg(rid))); }
            for d in &rm { self.shards[ci].slots[si].slugs.remove(d); self.loc.remove(d); }
            if self.shards[ci].slots[si].slugs.is_empty() { self.shards[ci].slots.remove(si); continue; }
            let nr = self.rid();
            self.shards[ci].slots[si].rid = nr;
            for x in &self.shards[ci].slots[si].slugs { if let Some(l) = self.loc.get_mut(x) { l.1 = nr; } }
            if up(ci) { out.push(PmCmd::Send(ci, sub_msg(nr, &self.shards[ci].slots[si].slugs))); }
        }
        let fresh: Vec<String> = add.iter().filter(|s| !self.loc.contains_key(*s)).cloned().collect();
        if gate.rejected { self.overflow.extend(fresh); return self.count(out); }
        let mut seen: rustc_hash::FxHashSet<String> = Default::default();
        let mut todo: Vec<String> = std::mem::take(&mut self.overflow).into_iter().chain(fresh).filter(|s| seen.insert(s.clone())).collect();
        let mut opened = false;
        while !todo.is_empty() {
            let target = (0..self.shards.len()).find(|&i| Self::free(&self.shards[i]) > 0);
            let ci = match target {
                Some(i) => i,
                None => {
                    let all_up = (0..self.shards.len()).all(isup);
                    if opened || gate.ramp_stopped || !all_up || self.shards.len() >= PM_MAX_CONN { self.overflow.extend(todo); break; }
                    self.shards.push(PmShard::default());
                    opened = true;
                    out.push(PmCmd::Open(self.shards.len() - 1));
                    self.shards.len() - 1
                }
            };
            // 1) top up part-full slots (resubscribe under a new id), 2) new slots
            for si in 0..self.shards[ci].slots.len() {
                if todo.is_empty() { break; }
                let room = PM_PER_SUB - self.shards[ci].slots[si].slugs.len();
                if room == 0 { continue; }
                let take: Vec<String> = todo.drain(..room.min(todo.len())).collect();
                let old = self.shards[ci].slots[si].rid;
                let rid = self.rid();
                let slot = &mut self.shards[ci].slots[si];
                slot.slugs.extend(take);
                slot.rid = rid;
                for x in &slot.slugs { self.loc.insert(x.clone(), (ci, rid)); }
                if up(ci) { out.push(PmCmd::Send(ci, unsub_msg(old))); out.push(PmCmd::Send(ci, sub_msg(rid, &self.shards[ci].slots[si].slugs))); }
            }
            while !todo.is_empty() && self.shards[ci].slots.len() < PM_SUBS_PER_CONN {
                let take: BTreeSet<String> = todo.drain(..PM_PER_SUB.min(todo.len())).collect();
                let rid = self.rid();
                for x in &take { self.loc.insert(x.clone(), (ci, rid)); }
                if up(ci) { out.push(PmCmd::Send(ci, sub_msg(rid, &take))); }
                self.shards[ci].slots.push(PmSlot { rid, slugs: take });
            }
        }
        self.count(out)
    }
    /// Bundle commands with the new connect message lists of every shard they touch (all serialization happens here,
    /// on the caller's thread; the trading thread only moves these into queues).
    pub fn prebuilt(&self, cmds: Vec<PmCmd>) -> PmPrebuilt {
        let mut touched: Vec<usize> = cmds.iter().map(|c| match c { PmCmd::Send(ci, _) | PmCmd::Open(ci) => *ci }).collect();
        touched.sort_unstable(); touched.dedup();
        let connect = touched.into_iter().map(|ci| (ci, std::sync::Arc::new(self.connect_msgs(ci)))).collect();
        PmPrebuilt { cmds, connect, overflow: self.overflow.len(), sent: self.sent, assigned: self.loc.len() }
    }
    fn count(&mut self, out: Vec<PmCmd>) -> Vec<PmCmd> { self.sent += out.iter().filter(|c| matches!(c, PmCmd::Send(..))).count() as u64; out }
}
