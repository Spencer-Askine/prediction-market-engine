//! r18: off-hot-path private order-stream observer for the ambiguous IOC create path.
//! The bot runs a single-threaded tokio loop and the PM order client blocks it on HTTP, so the main private WS
//! (feeds::pm_private_loop) cannot deliver frames while an order reply / evidence lookup is in flight. This module
//! keeps its OWN read-only private WS (SUBSCRIPTION_TYPE_ORDER) on a separate thread and records recent order
//! executions in memory. Nothing here runs on, locks, or allocates for the normal order path: the PM client only
//! reads the record from inside the ambiguous-reply error path.
use crate::sign::Signer;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

const KEEP_S: f64 = 120.0;
const MAX_EVENTS: usize = 4096;

#[derive(Clone, Debug)]
pub struct ObsEvt {
    /// local wall time (s) when this observer received the frame
    pub rx: f64,
    pub id: String,
    pub slug: String,
    pub intent: Option<String>,
    pub tif: Option<String>,
    pub price: Option<f64>,
    pub qty: Option<f64>,
    /// None = cumQuantity absent or unparsable (never treated as zero)
    pub cum: Option<f64>,
    pub state: String,
    pub exec_type: String,
    pub last_shares: Option<f64>,
    pub create_t: Option<f64>,
    pub snapshot: bool,
}

#[derive(Default)]
struct Obs {
    started: bool,
    connected: bool,
    /// bumped on every (re)connect; events carry the generation they arrived on
    gen: u64,
    /// wall time of the latest connect
    connected_since: f64,
    evs: Vec<(u64, ObsEvt)>,
}

fn obs() -> &'static Mutex<Obs> {
    static O: OnceLock<Mutex<Obs>> = OnceLock::new();
    O.get_or_init(|| Mutex::new(Obs::default()))
}

fn wall() -> f64 { crate::tm::now_utc() as f64 / 1e6 }

fn f64_of(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        Value::Object(o) => f64_of(o.get("value")),
        _ => None,
    }.filter(|x| x.is_finite())
}

fn mark_connected() {
    let mut o = obs().lock().unwrap_or_else(|e| e.into_inner());
    o.connected = true; o.gen += 1; o.connected_since = wall();
}
fn mark_disconnected() {
    let mut o = obs().lock().unwrap_or_else(|e| e.into_inner());
    o.connected = false;
}

/// Record every order execution in one private WS frame.
pub fn record_frame(raw: &[u8]) {
    let v: Value = match serde_json::from_slice(raw) { Ok(v) => v, Err(_) => return };
    let now = wall();
    let mut new: Vec<ObsEvt> = vec![];
    let mut push = |ord: &Value, exec: Option<&Value>, snapshot: bool| {
        let Some(id) = ord.get("id").and_then(|x| x.as_str()).filter(|s| !s.is_empty()) else { return };
        let s = |k: &str| ord.get(k).and_then(|x| x.as_str()).filter(|x| !x.is_empty()).map(String::from);
        let intent = s("intent").or_else(|| {
            let y = ord.get("outcomeSide")?.as_str()? == "OUTCOME_SIDE_YES";
            let b = ord.get("action")?.as_str()? == "ORDER_ACTION_BUY";
            Some(match (b, y) { (true, true) => "ORDER_INTENT_BUY_LONG", (true, false) => "ORDER_INTENT_BUY_SHORT",
                (false, true) => "ORDER_INTENT_SELL_LONG", (false, false) => "ORDER_INTENT_SELL_SHORT" }.to_string())
        });
        new.push(ObsEvt {
            rx: now, id: id.to_string(),
            slug: ord.get("marketSlug").or_else(|| ord.get("market_slug")).and_then(|x| x.as_str()).unwrap_or("").to_string(),
            intent, tif: s("tif"), price: f64_of(ord.get("price")), qty: f64_of(ord.get("quantity")),
            cum: f64_of(ord.get("cumQuantity").or_else(|| ord.get("cum_quantity"))),
            state: s("state").unwrap_or_default(),
            exec_type: exec.and_then(|e| e.get("type")).and_then(|x| x.as_str()).unwrap_or("").to_string(),
            last_shares: exec.and_then(|e| f64_of(e.get("lastShares").or_else(|| e.get("last_shares")))),
            create_t: crate::live::common::parse_ts(ord.get("createTime")),
            snapshot,
        });
    };
    if let Some(snap) = v.get("orderSubscriptionSnapshot").or_else(|| v.get("order_subscription_snapshot")) {
        for o in snap.get("orders").and_then(|x| x.as_array()).map(|a| a.as_slice()).unwrap_or(&[]) { push(o, None, true); }
    }
    if let Some(upd) = v.get("orderSubscriptionUpdate").or_else(|| v.get("order_subscription_update")) {
        if let Some(exec) = upd.get("execution") {
            if let Some(ord) = exec.get("order") { push(ord, Some(exec), false); }
        } else if let Some(ord) = upd.get("order") {
            push(ord, Some(upd), false);
        }
    }
    if new.is_empty() { return; }
    let mut o = obs().lock().unwrap_or_else(|e| e.into_inner());
    let g = o.gen;
    for e in new { o.evs.push((g, e)); }
    o.evs.retain(|(_, e)| now - e.rx <= KEEP_S);
    if o.evs.len() > MAX_EVENTS { let n = o.evs.len() - MAX_EVENTS; o.evs.drain(..n); }
}

async fn run(signer: Signer) {
    let sub = r#"{"subscribe":{"requestId":"pm-r18-ioc-observer","subscriptionType":"SUBSCRIPTION_TYPE_ORDER"}}"#;
    let mut backoff = 1.0f64;
    loop {
        let res: Result<(), String> = async {
            let mut req = format!("wss://{}{}", crate::feeds::PM_WS_HOST, crate::feeds::PM_PRIVATE_WS_PATH)
                .into_client_request().map_err(|e| e.to_string())?;
            let ts = crate::tm::now_utc() as u64 / 1000;
            for (k, v) in signer.header_pairs(ts, "GET", crate::feeds::PM_PRIVATE_WS_PATH) {
                let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(k.as_bytes()).map_err(|e| e.to_string())?;
                req.headers_mut().insert(name, tokio_tungstenite::tungstenite::http::HeaderValue::from_str(&v).map_err(|e| e.to_string())?);
            }
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {}", e))?;
            ws.send(Message::Text(sub.to_string())).await.map_err(|e| e.to_string())?;
            mark_connected();
            backoff = 1.0;
            let mut ping = tokio::time::interval(Duration::from_secs(25));
            ping.tick().await;
            let mut last_rx = std::time::Instant::now();
            loop {
                tokio::select! {
                    fr = ws.next() => match fr {
                        Some(Ok(Message::Text(t))) => { last_rx = std::time::Instant::now(); record_frame(t.as_bytes()); }
                        Some(Ok(Message::Binary(b))) => { last_rx = std::time::Instant::now(); record_frame(&b); }
                        Some(Ok(Message::Ping(p))) => { last_rx = std::time::Instant::now(); let _ = ws.send(Message::Pong(p)).await; }
                        Some(Ok(Message::Close(_))) | None => return Err("closed".into()),
                        Some(Ok(_)) => { last_rx = std::time::Instant::now(); }
                        Some(Err(e)) => return Err(e.to_string()),
                    },
                    _ = ping.tick() => {
                        if last_rx.elapsed() > Duration::from_secs(60) { return Err("silent >60s".into()); }
                        ws.send(Message::Ping(Vec::new())).await.map_err(|e| e.to_string())?;
                    }
                }
            }
        }.await;
        let _ = res;
        mark_disconnected();
        tokio::time::sleep(Duration::from_secs_f64(backoff)).await;
        backoff = (backoff * 2.0).min(60.0);
    }
}

/// Start the observer thread once (live only). If it cannot start, the observer stays "not started", which keeps
/// the existing fail-closed ambiguous-reply behaviour.
pub fn start(signer: Signer) {
    {
        let mut o = obs().lock().unwrap_or_else(|e| e.into_inner());
        if o.started { return; }
        o.started = true;
    }
    let _ = std::thread::Builder::new().name("pm-ioc-observer".into()).spawn(move || {
        if let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() { rt.block_on(run(signer)); }
    });
}

pub struct View { pub evs: Vec<ObsEvt> }

/// Recorded events, but only if the observer has been connected without interruption since before `since` (wall s).
/// None = no trustworthy record (not started, disconnected, or reconnected after `since`).
pub fn view_since(since: f64) -> Option<View> {
    let o = obs().lock().unwrap_or_else(|e| e.into_inner());
    if !o.started || !o.connected || o.connected_since > since { return None; }
    let g = o.gen;
    Some(View { evs: o.evs.iter().filter(|(eg, _)| *eg == g).map(|(_, e)| e.clone()).collect() })
}

/// r19: (started, connected) of the observer, for the ambiguous-path diagnostic only.
pub fn status() -> (bool, bool) {
    let o = obs().lock().unwrap_or_else(|e| e.into_inner());
    (o.started, o.connected)
}

#[cfg(test)]
pub fn test_reset(started: bool, connected_since: Option<f64>) {
    let mut o = obs().lock().unwrap_or_else(|e| e.into_inner());
    *o = Obs::default();
    o.started = started;
    if let Some(t) = connected_since { o.connected = true; o.gen = 1; o.connected_since = t; }
}
#[cfg(test)]
pub fn test_disconnect() { mark_disconnected(); }
