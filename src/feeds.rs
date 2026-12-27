//! Venue WebSocket connections (read-only market data). Single-threaded (tokio current_thread + LocalSet): each frame
//! is parsed and applied to the books, then the matcher and engine run inline on the same thread; no queues or locks.
//! Kalshi: authenticated WS (200 allowed per user), 1 connection per <= 300 matched tickers (kfeed_connections, 2 max in use), orderbook_delta,
//!   reconnect with exponential backoff 1 s .. 60 s (also on 429). Sequence gap -> fresh snapshots.
//! Polymarket US: wss://api.polymarket.us/v1/ws/markets, <= 10 subscriptions x 100 slugs per connection. Extra
//!   connections ramp ONE AT A TIME and only after the previous one is up; the first rejection stops the ramp
//!   (no new subscriptions for 600 s). No REST polling at all. Mid-run adds/drops: see discovery.rs.
use crate::kbook::{Handled, KFeedSet};
use crate::pmbook::{PmBooks, PmHandled};
use crate::sign::Signer;
use futures_util::{SinkExt, StreamExt};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};

pub const KALSHI_WS_HOST: &str = "api.elections.kalshi.com";
pub const KALSHI_WS_PATH: &str = "/trade-api/ws/v2";
pub const PM_WS_HOST: &str = "api.polymarket.us";
pub const PM_WS_PATH: &str = "/v1/ws/markets";
pub const PM_PRIVATE_WS_PATH: &str = "/v1/ws/private";
pub const PM_SUBS_PER_CONN: usize = 10;
pub const PM_PER_SUB: usize = 100;

pub fn wall_ms() -> f64 { crate::tm::now_utc() as f64 / 1000.0 }

pub struct Backoff { pub s: f64 }
impl Backoff { pub fn new() -> Self { Backoff { s: 1.0 } } pub fn next(&mut self) -> f64 { let w = self.s; self.s = (self.s * 2.0).min(60.0); w } pub fn reset(&mut self) { self.s = 1.0 } }
impl Default for Backoff { fn default() -> Self { Self::new() } }

pub(crate) fn signed_request(host: &str, path: &str, signer: &Signer) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, String> {
    let mut req = format!("wss://{}{}", host, path).into_client_request().map_err(|e| e.to_string())?;
    let ts = crate::tm::now_utc() as u64 / 1000;
    for (k, v) in signer.header_pairs(ts, "GET", path) {
        let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(k.as_bytes()).map_err(|e| e.to_string())?;
        req.headers_mut().insert(name, HeaderValue::from_str(&v).map_err(|e| e.to_string())?);
    }
    Ok(req)
}

/// Callback into the core after a book changed: (venue, id, recv wall ms)
pub type OnBook = Rc<dyn Fn(crate::fees::Venue, &str, f64)>;

/// One Kalshi connection (shard ci of the set). Shard 0 always connects, as the single feed did; a later shard connects only
/// while it has tickers. Backoff, subscribe and sequence-gap handling are the single-connection ones, per shard.
pub async fn kalshi_loop(set: Rc<RefCell<KFeedSet>>, ci: usize, signer: Rc<Signer>, on_book: OnBook, log: Rc<dyn Fn(String)>) {
    let mut bo = Backoff::new();
    let mut id = 0u64;
    let tag = if ci == 0 { "kalshi feed".to_string() } else { format!("kalshi feed {}", ci) };
    loop {
        while ci > 0 && set.borrow().shards[ci].wanted.is_empty() { tokio::time::sleep(Duration::from_millis(500)).await; }
        let r: Result<(), String> = async {
            let req = signed_request(KALSHI_WS_HOST, KALSHI_WS_PATH, &signer)?;
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {}", e))?;
            // one subscribe for everything wanted now; later adds/drops ride update_subscription on its sid (take_cmds)
            let first = { let mut s = set.borrow_mut(); let f = &mut s.shards[ci]; f.on_connect(); f.take_cmds(&mut id) };
            for m in first { ws.send(Message::Text(m)).await.map_err(|e| e.to_string())?; }
            bo.reset();
            let mut tick = tokio::time::interval(Duration::from_millis(50));
            loop {
                tokio::select! {
                    fr = ws.next() => {
                        let fr = match fr { Some(Ok(f)) => f, Some(Err(e)) => return Err(e.to_string()), None => return Err("socket closed".into()) };
                        let now = wall_ms();
                        let data: Vec<u8> = match fr { Message::Text(t) => t.into_bytes(), Message::Binary(b) => b, Message::Ping(p) => { let _ = ws.send(Message::Pong(p)).await; continue } Message::Close(_) => return Err("closed".into()), _ => continue };
                        let h = set.borrow_mut().shards[ci].handle(&data, now);
                        match h { Handled::Book(tk) => on_book(crate::fees::Venue::Kalshi, &tk, now), Handled::Gap => log(format!("{}: sequence gap, asking for fresh snapshots", tag)), _ => {} }
                    }
                    _ = tick.tick() => {
                        let cmds = set.borrow_mut().shards[ci].take_cmds(&mut id);
                        for m in cmds { ws.send(Message::Text(m)).await.map_err(|e| e.to_string())?; }
                    }
                }
            }
        }.await;
        set.borrow_mut().shards[ci].on_disconnect();
        let w = bo.next();
        log(format!("{} dropped ({}); retry in {:.0}s", tag, r.err().unwrap_or_default(), w));
        tokio::time::sleep(Duration::from_secs_f64(w)).await;
    }
}

/// Split slugs into connection plans: <= 10 subscriptions of <= 100 slugs each.
pub fn plan_pm(slugs: &[String]) -> Vec<Vec<Vec<String>>> {
    let mut s = slugs.to_vec(); s.sort(); s.dedup();
    let subs: Vec<Vec<String>> = s.chunks(PM_PER_SUB).map(|c| c.to_vec()).collect();
    subs.chunks(PM_SUBS_PER_CONN).map(|c| c.to_vec()).collect()
}

pub struct PmConnState { pub connected: Vec<bool>, pub rejected_until_ms: f64, pub ramp_stopped: bool }
impl PmConnState {
    pub fn gate(&self, now_ms: f64) -> crate::discovery::PmGate { crate::discovery::PmGate { ramp_stopped: self.ramp_stopped, rejected: now_ms < self.rejected_until_ms } }
}

/// PM US subscriptions: the planner (logger pmshard slot scheme) plus one command queue per open connection.
/// replan() is called from the main tick (startup, every matches reload, and every 2 s while slugs wait in overflow
/// or a ramp step is pending); it never runs inside a frame handler.
pub struct PmFeed {
    /// per shard: the subscription messages a (re)connect sends; replaced (pointer move) with each applied bundle
    connect: Rc<RefCell<Vec<std::sync::Arc<Vec<String>>>>>,
    pub shared: std::sync::Arc<crate::discovery::PmShared>,
    pub overflow_n: usize, pub sent_n: u64, pub assigned_n: usize,
    pub state: Rc<RefCell<PmConnState>>,
    txs: Vec<tokio::sync::mpsc::UnboundedSender<String>>,
    books: Rc<RefCell<PmBooks>>, signer: Rc<Signer>, on_book: OnBook, log: Rc<dyn Fn(String)>,
}
impl PmFeed {
    pub fn new(books: Rc<RefCell<PmBooks>>, state: Rc<RefCell<PmConnState>>, signer: Rc<Signer>, on_book: OnBook, log: Rc<dyn Fn(String)>) -> PmFeed {
        PmFeed { connect: Rc::new(RefCell::new(vec![])), shared: Default::default(), overflow_n: 0, sent_n: 0, assigned_n: 0, state, txs: vec![], books, signer, on_book, log }
    }
    /// Apply a bundle built by the planner on the discovery thread (or at startup). Must run inside the LocalSet (it may
    /// spawn a connection task). No serialization here: snapshots are pointer moves, messages go straight to the queues.
    /// The snapshot is stored before the messages are queued, both on this thread, so a connection that comes up later
    /// subscribes the post-bundle state, and one that is up gets the messages in order.
    pub fn run_prebuilt(&mut self, pb: crate::discovery::PmPrebuilt) -> usize {
        self.overflow_n = pb.overflow; self.sent_n = pb.sent; self.assigned_n = pb.assigned;
        { let mut c = self.connect.borrow_mut(); for (ci, msgs) in pb.connect { if c.len() <= ci { c.resize(ci + 1, Default::default()); } c[ci] = msgs; } }
        let n = pb.cmds.len();
        for c in pb.cmds {
            match c {
                crate::discovery::PmCmd::Send(ci, m) => { if let Some(tx) = self.txs.get(ci) { let _ = tx.send(m); } }
                crate::discovery::PmCmd::Open(ci) => {
                    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                    self.txs.push(tx);
                    self.state.borrow_mut().connected.push(false);
                    debug_assert_eq!(self.txs.len(), ci + 1);
                    (self.log)(format!("pm: opening connection {} (ramp: one at a time)", ci));
                    tokio::task::spawn_local(pm_conn(ci, rx, self.connect.clone(), self.shared.clone(), self.books.clone(), self.state.clone(), self.signer.clone(), self.on_book.clone(), self.log.clone()));
                }
            }
        }
        n
    }
    pub fn overflow(&self) -> usize { self.overflow_n }
}

async fn pm_conn(ci: usize, mut rx: tokio::sync::mpsc::UnboundedReceiver<String>, connect: Rc<RefCell<Vec<std::sync::Arc<Vec<String>>>>>, shared: std::sync::Arc<crate::discovery::PmShared>, books: Rc<RefCell<PmBooks>>, state: Rc<RefCell<PmConnState>>, signer: Rc<Signer>, on_book: OnBook, log: Rc<dyn Fn(String)>) {
    let mut bo = Backoff::new();
    loop {
        if wall_ms() < state.borrow().rejected_until_ms { tokio::time::sleep(Duration::from_secs(5)).await; continue; }
        let r: Result<(), String> = async {
            let req = signed_request(PM_WS_HOST, PM_WS_PATH, &signer)?;
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {}", e))?;
            // snapshot the plan and mark up in one step (single thread): later diffs arrive via rx, in order
            while rx.try_recv().is_ok() {}
            let subs = connect.borrow().get(ci).cloned().unwrap_or_default();
            state.borrow_mut().connected[ci] = true; shared.set_connected(ci, true);
            books.borrow_mut().conn_up(ci, wall_ms());
            for m in subs.iter() { ws.send(Message::Text(m.clone())).await.map_err(|e| e.to_string())?; }
            bo.reset();
            let mut seen = 0u32;
            loop {
                tokio::select! {
                    fr = ws.next() => {
                        let fr = match fr { Some(f) => f.map_err(|e| e.to_string())?, None => break };
                        let now = wall_ms();
                        let data: Vec<u8> = match fr { Message::Text(t) => t.into_bytes(), Message::Binary(b) => b, Message::Ping(p) => { let _ = ws.send(Message::Pong(p)).await; continue } Message::Close(_) => break, _ => continue };
                        let h = { let mut b = books.borrow_mut(); let h = b.handle(&data, now); b.note_frame(ci, &h, now); h };
                        if seen < 6 || matches!(h, PmHandled::Error) {
                            seen += 1;
                            let txt: String = String::from_utf8_lossy(&data).chars().take(300).collect();
                            log(format!("pm shard {} frame {}: {}", ci, seen, txt));
                        }
                        match h {
                            PmHandled::Changed(slug) => on_book(crate::fees::Venue::Pm, &slug, now),
                            PmHandled::LimitRejected => { let mut st = state.borrow_mut(); st.ramp_stopped = true; st.rejected_until_ms = now + crate::discovery::PM_REJECT_WAIT_MS; shared.set_rejected(st.rejected_until_ms); log(format!("pm shard {}: subscription limit reached; ramp stopped, no new subscriptions for 600 s", ci)); }
                            _ => {}
                        }
                    }
                    m = rx.recv() => { if let Some(m) = m { ws.send(Message::Text(m)).await.map_err(|e| e.to_string())?; } }
                }
            }
            Err("socket closed".into())
        }.await;
        state.borrow_mut().connected[ci] = false; shared.set_connected(ci, false);
        books.borrow_mut().on_disconnect(ci);
        let w = bo.next();
        log(format!("pm shard {} dropped ({}); retry in {:.0}s", ci, r.err().unwrap_or_default(), w));
        tokio::time::sleep(Duration::from_secs_f64(w)).await;
    }
}

/// Parsed order update, snapshot entry, or REST v2 execution from Polymarket US.
#[derive(Clone, Debug, PartialEq)]
pub struct PmOrderEvt {
    pub order_side: Option<String>,
    /// ORDER_INTENT_* when the venue reports it (authoritative for direction; NO quotes may show BUY_SHORT).
    pub order_intent: Option<String>,
    /// Order quantity when present (with a positive leaves_qty it can prove a cancel carried no new fill).
    pub order_qty: Option<f64>,
    pub id: String,
    pub slug: String,
    pub state: String,
    pub cum_qty: f64,
    pub leaves_qty: f64,
    pub avg_px: Option<f64>,
    pub last_shares: f64,
    pub last_px: Option<f64>,
    pub exec_type: String,
    pub is_snapshot: bool,
    pub reject_reason: Option<String>,
}

#[derive(Clone, Debug)]
pub enum PmPrivateEvt {
    Connected,
    Disconnected(String),
    Order(PmOrderEvt),
    /// r17: end of a batch of Order events that were already buffered on the Private WS when a fill arrived.
    /// Maker coalesces the batch's HedgeFill actions per pm_order_id before the synchronous hedge/unwind runs.
    FlushBatch,
    /// r17: start of such a batch (sent before its Order events).
    BeginBatch,
}

fn json_f64(v: &serde_json::Value) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn json_px(v: &serde_json::Value) -> Option<f64> {
    json_f64(v).or_else(|| v.get("value").and_then(json_f64))
}

pub(crate) fn parse_pm_order_obj(ord: &serde_json::Value, exec: Option<&serde_json::Value>, is_snapshot: bool) -> Option<PmOrderEvt> {
    let id = ord.get("id").and_then(|x| x.as_str())?.to_string();
    let slug = ord.get("marketSlug").or_else(|| ord.get("market_slug")).and_then(|x| x.as_str()).unwrap_or("").to_string();
    let state = ord.get("state").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let qty = ord.get("quantity").and_then(json_f64);
    let leaves = ord.get("leavesQuantity").or_else(|| ord.get("leaves_quantity")).and_then(json_f64);
    let leaves_qty = leaves.unwrap_or(0.0);
    // Missing terminal totals must reach the manager as unknown, never as confirmed zero.
    let cum_qty = match ord.get("cumQuantity").or_else(|| ord.get("cum_quantity")) {
        Some(v) => json_f64(v).unwrap_or(f64::NAN),
        None if is_snapshot && state == "ORDER_STATE_PARTIALLY_FILLED" => {
            match (qty, leaves) {
                (Some(q), Some(l)) if q.is_finite() && l > 0.0 && l < q => q - l,
                _ => f64::NAN,
            }
        }
        None if state == "ORDER_STATE_NEW" && exec.is_none_or(|e| {
            matches!(e.get("type").and_then(|t| t.as_str()), Some("EXECUTION_TYPE_NEW"))
        }) => 0.0,
        None => f64::NAN,
    };
    let avg_px = ord.get("avgPx").or_else(|| ord.get("avg_px")).and_then(json_px);
    let last_shares = exec.and_then(|e| e.get("lastShares").or_else(|| e.get("last_shares")).and_then(json_f64)).unwrap_or(0.0);
    let last_px = exec.and_then(|e| e.get("lastPx").or_else(|| e.get("last_px")).and_then(json_px));
    let exec_type = exec.and_then(|e| e.get("type").and_then(|x| x.as_str())).unwrap_or("").to_string();
    let reject_reason = exec
        .and_then(|e| e.get("orderRejectReason").or_else(|| e.get("order_reject_reason")).or_else(|| e.get("text")))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
        .map(String::from);
    let order_side = ord.get("side").map(|s| s.as_str().unwrap_or("").to_owned());
    let order_intent = ord.get("intent").and_then(|s| s.as_str()).filter(|s| !s.is_empty()).map(String::from);
    let order_qty = qty.filter(|q| q.is_finite());
    Some(PmOrderEvt { order_side, order_intent, order_qty, id, slug, state, cum_qty, leaves_qty, avg_px, last_shares, last_px, exec_type, is_snapshot, reject_reason })
}

/// Parse executions[] array from POST /v2/orders HTTP 200 response so fills during the 5s sync wait
/// are processed immediately even if Private WS lags.
pub fn parse_pm_v2_executions(v: &serde_json::Value) -> Vec<PmOrderEvt> {
    let mut out = Vec::new();
    if let Some(arr) = v.get("executions").and_then(|x| x.as_array()) {
        for exec in arr {
            if let Some(ord) = exec.get("order") {
                if let Some(ev) = parse_pm_order_obj(ord, Some(exec), false) {
                    out.push(ev);
                }
            }
        }
    }
    out
}

/// Parse one Polymarket US private WS frame (SUBSCRIPTION_TYPE_ORDER snapshot or update).
pub fn parse_pm_private_frame(raw: &[u8]) -> Vec<PmOrderEvt> {
    let v: serde_json::Value = match serde_json::from_slice(raw) {
        Ok(v) => v,
        Err(_) => return vec![],
    };
    let mut out = Vec::new();
    if let Some(snap) = v.get("orderSubscriptionSnapshot").or_else(|| v.get("order_subscription_snapshot")) {
        if let Some(arr) = snap.get("orders").and_then(|x| x.as_array()) {
            for o in arr {
                if let Some(ev) = parse_pm_order_obj(o, None, true) {
                    out.push(ev);
                }
            }
        }
    }
    if let Some(upd) = v.get("orderSubscriptionUpdate").or_else(|| v.get("order_subscription_update")) {
        if let Some(exec) = upd.get("execution") {
            if let Some(ord) = exec.get("order") {
                if let Some(ev) = parse_pm_order_obj(ord, Some(exec), false) {
                    out.push(ev);
                }
            }
        } else if let Some(ord) = upd.get("order") {
            if let Some(ev) = parse_pm_order_obj(ord, Some(upd), false) {
                out.push(ev);
            }
        } else if let Some(ev) = parse_pm_order_obj(upd, Some(upd), false) {
            out.push(ev);
        }
    }
    out
}

/// Polymarket US Private WebSocket loop (wss://api.polymarket.us/v1/ws/private, SUBSCRIPTION_TYPE_ORDER).
/// Fail-closed: sends periodic 25s WS pings, enforces a 60s silence watchdog (well below the 180s/10m ALB
/// limits), and notifies on_evt with Connected / Disconnected so MakerManager immediately cancels resting quotes.
pub async fn pm_private_loop(signer: Rc<Signer>, on_evt: Rc<dyn Fn(PmPrivateEvt)>, log: Rc<dyn Fn(String)>) {
    let mut bo = Backoff::new();
    let sub_msg = r#"{"subscribe":{"requestId":"pm-maker-orders-1","subscriptionType":"SUBSCRIPTION_TYPE_ORDER"}}"#.to_string();
    loop {
        let r: Result<(), String> = async {
            let req = signed_request(PM_WS_HOST, PM_PRIVATE_WS_PATH, &signer)?;
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {}", e))?;
            ws.send(Message::Text(sub_msg.clone())).await.map_err(|e| e.to_string())?;
            bo.reset();
            log("pm private ws: connected and subscribed to SUBSCRIPTION_TYPE_ORDER".into());
            on_evt(PmPrivateEvt::Connected);
            let mut ping_iv = tokio::time::interval(Duration::from_secs(25));
            ping_iv.tick().await; // consume immediate first tick
            let mut last_rx = std::time::Instant::now();
            let mut pending: std::collections::VecDeque<Message> = std::collections::VecDeque::new();
            let mut end_after_batch: Option<String> = None;
            loop {
              if pending.is_empty() && end_after_batch.is_some() { return Err(end_after_batch.take().unwrap_or_default()); }
              let fr = if let Some(m) = pending.pop_front() { Some(Ok(m)) } else {
                tokio::select! {
                    fr = ws.next() => { fr }
                    _ = ping_iv.tick() => {
                        if last_rx.elapsed() > Duration::from_secs(60) {
                            return Err("private ws silent >60s".into());
                        }
                        ws.send(Message::Ping(Vec::new())).await.map_err(|e| e.to_string())?;
                        continue;
                    }
                }
              };
              {
                        let mut evs: Vec<PmOrderEvt> = Vec::new();
                        let mut is_data = false;
                        match fr {
                            Some(Ok(Message::Text(t))) => {
                                last_rx = std::time::Instant::now();
                                crate::wire_capture::pm_ws_private(t.as_bytes());
                                evs.extend(parse_pm_private_frame(t.as_bytes()));
                                is_data = true;
                            }
                            Some(Ok(Message::Binary(b))) => {
                                last_rx = std::time::Instant::now();
                                crate::wire_capture::pm_ws_private(&b);
                                evs.extend(parse_pm_private_frame(&b));
                                is_data = true;
                            }
                            Some(Ok(Message::Ping(p))) => {
                                last_rx = std::time::Instant::now();
                                let _ = ws.send(Message::Pong(p)).await;
                            }
                            Some(Ok(Message::Pong(_))) => {
                                last_rx = std::time::Instant::now();
                            }
                            Some(Ok(Message::Close(_))) => return Err("closed".into()),
                            Some(Ok(_)) => {}
                            Some(Err(e)) => return Err(e.to_string()),
                            None => return Err("socket closed".into()),
                        }
                        // r17: when a fill frame arrives, also take order frames already buffered on the socket
                        // (never waiting for frames not yet arrived), so a multi-contract sweep is hedged once.
                        let mut batched = false;
                        if is_data && evs.iter().any(|e| e.cum_qty > 0.0 && (e.exec_type == "EXECUTION_TYPE_FILL" || e.exec_type == "EXECUTION_TYPE_PARTIAL_FILL")) {
                            use futures_util::future::FutureExt;
                            let mut drained: Vec<Message> = Vec::new();
                            for _ in 0..32 {
                                match ws.next().now_or_never() {
                                    Some(Some(Ok(m))) => {
                                        last_rx = std::time::Instant::now();
                                        let data: Option<Vec<u8>> = match &m {
                                            Message::Text(t) => Some(t.as_bytes().to_vec()),
                                            Message::Binary(b) => Some(b.to_vec()),
                                            _ => None,
                                        };
                                        let stop = data.is_none() || matches!(m, Message::Close(_));
                                        drained.push(m);
                                        if stop { break; }
                                    }
                                    Some(Some(Err(e))) => { end_after_batch = Some(e.to_string()); break; }
                                    Some(None) => { end_after_batch = Some("socket closed".into()); break; }
                                    None => break,
                                }
                            }
                            for m in drained {
                                match m {
                                    Message::Text(t) => {
                                        crate::wire_capture::pm_ws_private(t.as_bytes());
                                        evs.extend(parse_pm_private_frame(t.as_bytes()));
                                        batched = true;
                                    }
                                    Message::Binary(b) => {
                                        crate::wire_capture::pm_ws_private(&b);
                                        evs.extend(parse_pm_private_frame(&b));
                                        batched = true;
                                    }
                                    other => pending.push_back(other),
                                }
                            }
                        }
                        if batched { on_evt(PmPrivateEvt::BeginBatch); }
                        for ev in evs { on_evt(PmPrivateEvt::Order(ev)); }
                        if batched { on_evt(PmPrivateEvt::FlushBatch); }
              }
            }
        }.await;
        let why = r.err().unwrap_or_default();
        on_evt(PmPrivateEvt::Disconnected(why.clone()));
        let w = bo.next();
        log(format!("pm private ws dropped ({}); retry in {:.0}s", why, w));
        tokio::time::sleep(Duration::from_secs_f64(w)).await;
    }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn backoff_1_to_60() {
        let mut b = Backoff::new();
        let v: Vec<f64> = (0..8).map(|_| b.next()).collect();
        assert_eq!(v, vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0]);
        b.reset(); assert_eq!(b.next(), 1.0);
    }
    #[test]
    fn pm_plan_limits() {
        let slugs: Vec<String> = (0..2350).map(|i| format!("s{:05}", i)).collect();
        let p = plan_pm(&slugs);
        assert_eq!(p.len(), 3);
        assert!(p.iter().all(|c| c.len() <= 10 && c.iter().all(|s| s.len() <= 100)));
        assert_eq!(p.iter().map(|c| c.iter().map(|s| s.len()).sum::<usize>()).sum::<usize>(), 2350);
    }
    #[test]
    fn parse_pm_private_snapshot_and_update() {
        let snap = br#"{"requestId":"order-sub-1","subscriptionType":"SUBSCRIPTION_TYPE_ORDER","orderSubscriptionSnapshot":{"orders":[{"id":"ord-1","marketSlug":"btc-hr","side":"ORDER_SIDE_BUY","type":"ORDER_TYPE_LIMIT","price":{"value":"0.45","currency":"USD"},"quantity":4.0,"leavesQuantity":3.0,"state":"ORDER_STATE_PARTIALLY_FILLED"}]}}"#;
        let evs = parse_pm_private_frame(snap);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].id, "ord-1");
        assert_eq!(evs[0].slug, "btc-hr");
        assert_eq!(evs[0].cum_qty, 1.0);
        assert_eq!(evs[0].leaves_qty, 3.0);

        let upd = br#"{"requestId":"order-sub-1","subscriptionType":"SUBSCRIPTION_TYPE_ORDER","orderSubscriptionUpdate":{"execution":{"order":{"id":"ord-1","marketSlug":"btc-hr","quantity":"4","cumQuantity":"2","leavesQuantity":"2","state":"ORDER_STATE_PARTIALLY_FILLED","avgPx":{"value":"0.45","currency":"USD"}},"lastShares":"1","lastPx":{"value":"0.45","currency":"USD"},"type":"EXECUTION_TYPE_PARTIAL_FILL"}}}"#;
        let evs2 = parse_pm_private_frame(upd);
        assert_eq!(evs2.len(), 1);
        assert_eq!(evs2[0].cum_qty, 2.0);
        assert_eq!(evs2[0].last_shares, 1.0);
        assert_eq!(evs2[0].avg_px, Some(0.45));
        assert_eq!(evs2[0].exec_type, "EXECUTION_TYPE_PARTIAL_FILL");
        assert!(evs[0].is_snapshot);
        assert!(!evs2[0].is_snapshot);

        let v2_resp: serde_json::Value = serde_json::from_str(r#"{"id":"ord-2","pending":false,"executions":[{"order":{"id":"ord-2","marketSlug":"eth-hr","quantity":"2","cumQuantity":"2","leavesQuantity":"0","state":"ORDER_STATE_FILLED","avgPx":{"value":0.42,"currency":"USD"}},"lastShares":"2","lastPx":{"value":0.42,"currency":"USD"},"type":"EXECUTION_TYPE_FILL"}]}"#).unwrap();
        let evs3 = parse_pm_v2_executions(&v2_resp);
        assert_eq!(evs3.len(), 1);
        assert_eq!(evs3[0].id, "ord-2");
        assert_eq!(evs3[0].cum_qty, 2.0);
        assert_eq!(evs3[0].avg_px, Some(0.42));
    }
}

#[cfg(test)]
mod ws_host_tests {
    /// pt129 bug (found Dec 14): the Kalshi WS feed must use the elections host, never the order client's host.
    #[test]
    fn kalshi_ws_url_is_pinned_and_not_the_order_host() {
        assert_eq!(format!("wss://{}{}", super::KALSHI_WS_HOST, super::KALSHI_WS_PATH), "wss://api.elections.kalshi.com/trade-api/ws/v2");
        let src = include_str!("feeds.rs");
        assert!(!src.contains(&["live::", "kalshi::HOSTS"].concat()) && !src.contains(&["base", "_url"].concat()), "WS host must not come from the order client");
        assert!(!src.contains(&["external", "-api"].concat()));
    }
}
