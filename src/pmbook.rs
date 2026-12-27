//! Polymarket US market-data state (markets WebSocket, MARKET_DATA): top of book per slug + exchange time.
//! Same reduction as the logger's pm_handle: best bid = max bid px, best ask = min offer px, with their qty.
use crate::kbook::Num;
use rustc_hash::FxHashMap;
use serde::Deserialize;

#[derive(Deserialize, Debug, Default)]
pub struct Px { #[serde(default)] pub value: Option<Num> }
#[derive(Deserialize, Debug)]
#[serde(untagged)]
pub enum PxField { Obj(Px), N(Num) }
#[derive(Deserialize, Debug)]
pub struct Level { #[serde(default)] pub px: Option<PxField>, #[serde(default)] pub qty: Option<Num> }
#[derive(Deserialize, Debug)]
pub struct MarketData<'a> {
    #[serde(borrow, default, alias = "market_slug", rename = "marketSlug")] pub slug: Option<&'a str>,
    #[serde(default)] pub bids: Option<Vec<Level>>,
    #[serde(default, alias = "asks")] pub offers: Option<Vec<Level>>,
    #[serde(borrow, default, alias = "transact_time", rename = "transactTime")] pub transact_time: Option<&'a str>,
}
#[derive(Deserialize, Debug)]
pub struct PmMsg<'a> {
    #[serde(borrow, default, alias = "market_data", rename = "marketData")] pub md: Option<MarketData<'a>>,
    #[serde(borrow, default)] pub error: Option<&'a str>,
    #[serde(borrow, default)] pub message: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PmTop { pub bb: Option<f64>, pub ba: Option<f64>, pub bbs: Option<f64>, pub bas: Option<f64>, pub vts_ms: Option<f64>, pub recv_ms: f64 }

/// r24: per-connection liveness of the PM US markets WebSocket (mirrors r17's Kalshi shard liveness for Maker).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PmConnLive { pub up: bool, pub up_ms: f64, pub last_recv_ms: Option<f64> }

/// Maker PM book age when the book is not usable (disconnected, quiet connection, or top from before a reconnect).
pub const PM_MAKER_STALE_AGE_MS: f64 = 999_999.0;

#[derive(Default)]
pub struct PmBooks {
    pub tops: FxHashMap<String, PmTop>, pub msgs: u64, pub last_recv_ms: Option<f64>, pub limit_rejected: bool, pub errors: Vec<String>,
    /// r24: connection index each slug's book frames arrive on, and per-connection liveness.
    pub slug_conn: FxHashMap<String, usize>,
    pub conns: Vec<PmConnLive>,
}

pub enum PmHandled { Ignored, Book(String), Changed(String), LimitRejected, Error }

fn px(l: &Level) -> Option<f64> { match &l.px { Some(PxField::Obj(p)) => p.value.map(|v| v.0), Some(PxField::N(n)) => Some(n.0), None => None } }

impl PmBooks {
    pub fn handle(&mut self, raw: &[u8], now_ms: f64) -> PmHandled {
        self.msgs += 1;
        self.last_recv_ms = Some(now_ms);
        let m: PmMsg = match sonic_rs::from_slice(raw) { Ok(m) => m, Err(_) => return PmHandled::Ignored };
        if let Some(e) = m.error.or(m.message) {
            if m.md.is_none() {
                if e.to_lowercase().contains("max subscriptions") { self.limit_rejected = true; return PmHandled::LimitRejected; }
                if e.to_lowercase().contains("error") || m.error.is_some() { self.errors.push(e.chars().take(200).collect()); return PmHandled::Error; }
            }
        }
        let md = match m.md { Some(md) => md, None => return PmHandled::Ignored };
        let slug = match md.slug { Some(s) => s, None => return PmHandled::Ignored };
        let (mut bb, mut bs, mut ba, mut asz) = (None::<f64>, None, None::<f64>, None);
        for b in md.bids.iter().flatten() { if let Some(p) = px(b) { if bb.map_or(true, |x| p > x) { bb = Some(p); bs = b.qty.map(|q| q.0); } } }
        for a in md.offers.iter().flatten() { if let Some(p) = px(a) { if ba.map_or(true, |x| p < x) { ba = Some(p); asz = a.qty.map(|q| q.0); } } }
        let vts = md.transact_time.and_then(crate::tm::parse_iso_utc).map(|t| t as f64 / 1000.0);
        let top = PmTop { bb, ba, bbs: bs, bas: asz, vts_ms: vts, recv_ms: now_ms };
        let old = self.tops.insert(slug.to_string(), top);
        let same = old.map_or(false, |o| o.bb == top.bb && o.ba == top.ba && o.bbs == top.bbs && o.bas == top.bas);
        if same { PmHandled::Book(slug.to_string()) } else { PmHandled::Changed(slug.to_string()) }
    }
    fn conn_mut(&mut self, ci: usize) -> &mut PmConnLive {
        if self.conns.len() <= ci { self.conns.resize(ci + 1, PmConnLive::default()); }
        &mut self.conns[ci]
    }
    /// r24: connection ci (re)connected at now_ms. Tops received before this are not trusted by Maker until refreshed.
    pub fn conn_up(&mut self, ci: usize, now_ms: f64) { *self.conn_mut(ci) = PmConnLive { up: true, up_ms: now_ms, last_recv_ms: None }; }
    /// r24: PM market-data connection ci dropped: mark it down and clear every top that arrived on it, so no
    /// pre-disconnect BBO can look fresh to Maker or Taker after a reconnect (the resubscribe snapshot repopulates).
    /// Returns how many tops were cleared.
    pub fn on_disconnect(&mut self, ci: usize) -> usize {
        { let c = self.conn_mut(ci); c.up = false; c.last_recv_ms = None; }
        let before = self.tops.len();
        let slug_conn = &self.slug_conn;
        self.tops.retain(|s, _| slug_conn.get(s.as_str()) != Some(&ci));
        before - self.tops.len()
    }
    /// r24: record a frame on connection ci (any frame keeps the connection live; book frames also map their slug).
    pub fn note_frame(&mut self, ci: usize, h: &PmHandled, now_ms: f64) {
        self.conn_mut(ci).last_recv_ms = Some(now_ms);
        if let PmHandled::Book(s) | PmHandled::Changed(s) = h {
            if self.slug_conn.get(s.as_str()) != Some(&ci) { self.slug_conn.insert(s.clone(), ci); }
        }
    }
    /// r24: PM book age for Maker. Connection-level liveness like r17's Kalshi check: a quiet slug on a live, connected
    /// connection is fresh (0.0); a disconnected connection, one with no frame within max_age_ms, or a top received
    /// before the current connection came up is stale (PM_MAKER_STALE_AGE_MS). Slugs never seen on a tracked
    /// connection fall back to the r23 per-slug delta age.
    pub fn maker_age_ms(&self, slug: &str, now_ms: f64, max_age_ms: f64) -> f64 {
        let Some(top) = self.tops.get(slug) else { return PM_MAKER_STALE_AGE_MS };
        let Some(&ci) = self.slug_conn.get(slug) else { return (now_ms - top.recv_ms).max(0.0) };
        let Some(c) = self.conns.get(ci) else { return PM_MAKER_STALE_AGE_MS };
        let conn_age = c.last_recv_ms.map(|r| (now_ms - r).max(0.0)).unwrap_or(f64::INFINITY);
        if c.up && top.recv_ms >= c.up_ms && conn_age <= max_age_ms { 0.0 } else { PM_MAKER_STALE_AGE_MS }
    }
    pub fn sub_msg(rid: u64, slugs: &[String]) -> String {
        let mut s: Vec<&String> = slugs.iter().collect(); s.sort();
        // request_id must be a STRING (a number gets {"error":"invalid_message"}), same "s<n>" ids as the logger's pmshard
        serde_json::json!({"subscribe": {"request_id": format!("s{}", rid), "subscription_type": 1, "market_slugs": s}}).to_string()
    }
}

#[cfg(test)]
mod r24_pm_liveness_tests {
    use super::*;
    fn frame(slug: &str, bid: &str) -> Vec<u8> {
        format!(r#"{{"marketData":{{"marketSlug":"{}","bids":[{{"px":{{"value":"{}"}},"qty":"10"}}],"offers":[{{"px":{{"value":"0.44"}},"qty":"10"}}]}}}}"#, slug, bid).into_bytes()
    }
    fn feed(b: &mut PmBooks, ci: usize, slug: &str, bid: &str, now: f64) {
        let h = b.handle(&frame(slug, bid), now);
        b.note_frame(ci, &h, now);
    }
    #[test]
    fn r24_quiet_slug_on_live_connection_is_fresh() {
        let mut b = PmBooks::default();
        b.conn_up(0, 0.0);
        feed(&mut b, 0, "quiet", "0.35", 1_000.0);
        // 10 s with no delta for "quiet", but the connection keeps receiving other slugs.
        for t in (1_500..=11_000).step_by(500) { feed(&mut b, 0, "busy", "0.40", t as f64); }
        assert_eq!(b.maker_age_ms("quiet", 11_000.0, 2_000.0), 0.0);
        // r23 per-slug delta age would have been 10 s (> 2 s) and blocked Maker.
        assert!(11_000.0 - b.tops["quiet"].recv_ms > 2_000.0);
    }
    #[test]
    fn r24_quiet_connection_is_stale() {
        let mut b = PmBooks::default();
        b.conn_up(0, 0.0);
        feed(&mut b, 0, "s", "0.35", 1_000.0);
        assert_eq!(b.maker_age_ms("s", 2_900.0, 2_000.0), 0.0);
        assert_eq!(b.maker_age_ms("s", 3_001.0, 2_000.0), PM_MAKER_STALE_AGE_MS);
    }
    #[test]
    fn r24_disconnect_invalidates_and_reconnect_needs_fresh_top() {
        let mut b = PmBooks::default();
        b.conn_up(0, 0.0);
        feed(&mut b, 0, "s", "0.35", 1_000.0);
        feed(&mut b, 0, "t", "0.30", 1_000.0);
        assert_eq!(b.on_disconnect(0), 2);
        assert_eq!(b.maker_age_ms("s", 1_010.0, 2_000.0), PM_MAKER_STALE_AGE_MS, "disconnected book looked fresh");
        assert!(!b.tops.contains_key("s") && !b.tops.contains_key("t"), "stale tops cleared on disconnect");
        // Reconnect: frames resume on other slugs; "s" has no top until its own snapshot arrives -> stale.
        b.conn_up(0, 2_000.0);
        feed(&mut b, 0, "t", "0.31", 2_100.0);
        assert_eq!(b.maker_age_ms("s", 2_200.0, 2_000.0), PM_MAKER_STALE_AGE_MS);
        assert_eq!(b.maker_age_ms("t", 2_200.0, 2_000.0), 0.0);
        feed(&mut b, 0, "s", "0.35", 2_300.0);
        assert_eq!(b.maker_age_ms("s", 2_400.0, 2_000.0), 0.0);
    }
    #[test]
    fn r24_per_connection_isolation_and_fallbacks() {
        let mut b = PmBooks::default();
        b.conn_up(0, 0.0);
        b.conn_up(1, 0.0);
        feed(&mut b, 0, "a", "0.35", 1_000.0);
        feed(&mut b, 1, "b", "0.35", 1_000.0);
        assert_eq!(b.on_disconnect(1), 1);
        assert!(b.tops.contains_key("a") && !b.tops.contains_key("b"), "only the dropped shard's slugs are cleared");
        assert_eq!(b.maker_age_ms("a", 1_100.0, 2_000.0), 0.0);
        assert_eq!(b.maker_age_ms("b", 1_100.0, 2_000.0), PM_MAKER_STALE_AGE_MS);
        // Missing top: stale. Untracked slug (no note_frame): r23 per-slug delta age.
        assert_eq!(b.maker_age_ms("none", 1_100.0, 2_000.0), PM_MAKER_STALE_AGE_MS);
        let mut u = PmBooks::default();
        u.handle(&frame("x", "0.35"), 1_000.0);
        assert_eq!(u.maker_age_ms("x", 1_250.0, 2_000.0), 250.0);
    }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn parse_market_data() {
        let mut b = PmBooks::default();
        let raw = br#"{"marketData":{"marketSlug":"btc-above-100000","bids":[{"px":{"value":"0.41","currency":"USD"},"qty":"12"},{"px":{"value":"0.43"},"qty":"3"}],"offers":[{"px":{"value":"0.47"},"qty":"5"},{"px":{"value":"0.45"},"qty":"2.5"}],"transactTime":"2026-12-14T21:00:00.123456789Z"}}"#;
        assert!(matches!(b.handle(raw, 10.0), PmHandled::Changed(_)));
        let t = b.tops["btc-above-100000"];
        assert_eq!((t.bb, t.bbs, t.ba, t.bas), (Some(0.43), Some(3.0), Some(0.45), Some(2.5)));
        assert!(t.vts_ms.is_some());
        assert!(matches!(b.handle(raw, 11.0), PmHandled::Book(_)));
        assert!(matches!(b.handle(br#"{"error":"max subscriptions per connection exceeded"}"#, 12.0), PmHandled::LimitRejected));
        let m = PmBooks::sub_msg(3, &["b".into(), "a".into()]);
        assert!(m.contains(r#""market_slugs":["a","b"]"#) && m.contains(r#""request_id":"s3""#), "{}", m);
    }
}
