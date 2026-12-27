//! Temporary, strictly redacted wire capture (OFF the trading path).
//!
//! Enabled only when the env var PMR_WIRE_CAPTURE_PATH is set to a non-empty path (read once, cached in a OnceLock).
//! When unset/empty every hook is a single OnceLock load + Option check: no allocation, no clock read, no lock.
//! When enabled, the hook copies the payload and hands it to a bounded channel with try_send (capacity 256):
//! if the channel is full the event is dropped and counted, and the caller never blocks.
//! A dedicated background thread does the JSON parsing, the recursive redaction and the file appends
//! (file created with 0600 on Unix). Writing stops for good once 2,000 lines or 20 MiB have been written.
//! Never records request headers, signatures, API keys or credentials.
use serde_json::{json, Map, Value};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub const ENV_PATH: &str = "PMR_WIRE_CAPTURE_PATH";
pub const QUEUE_CAP: usize = 256;
pub const MAX_LINES: u64 = 2_000;
pub const MAX_BYTES: u64 = 20 * 1024 * 1024;
/// Payloads larger than this are stored truncated (bounds memory held by the queue).
pub const MAX_PAYLOAD: usize = 64 * 1024;
const MAX_QUEUED_BYTES: u64 = 16 * 1024 * 1024;

const SENSITIVE: [&str; 8] = ["signature", "api_key", "apikey", "authorization", "token", "secret", "passphrase", "private_key"];

enum Payload { Raw(Vec<u8>), Json(Value) }
struct Event { ts_ms: u64, venue: &'static str, kind: &'static str, http_status: Option<u16>, payload: Payload, size: u64 }

pub struct Capture {
    tx: SyncSender<Event>,
    queued_bytes: std::sync::Arc<AtomicU64>,
    dropped: AtomicU64,
}

static CAPTURE: OnceLock<Option<Capture>> = OnceLock::new();

#[inline]
fn capture() -> Option<&'static Capture> {
    CAPTURE.get_or_init(|| {
        let path = std::env::var_os(ENV_PATH)?;
        if path.is_empty() { return None; }
        Capture::start(std::path::PathBuf::from(path), QUEUE_CAP, MAX_LINES, MAX_BYTES).ok()
    }).as_ref()
}

/// True when capture is on.
#[inline]
pub fn enabled() -> bool { capture().is_some() }

fn now_ms() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0) }

/// Raw Polymarket US private WS frame (text or binary), exactly as received.
#[inline]
pub fn pm_ws_private(raw: &[u8]) {
    if let Some(c) = capture() { let b = clip(raw); let n = b.len() as u64; c.submit(Event { ts_ms: now_ms(), venue: "polymarket_us", kind: "pm_ws_private", http_status: None, payload: Payload::Raw(b), size: n }); }
}

/// Raw GET /v1/order/{id} reply (status + body) when verifying/polling a PM order.
#[inline]
pub fn pm_get_order(status: u16, body: &Value) {
    if let Some(c) = capture() { c.submit(Event { ts_ms: now_ms(), venue: "polymarket_us", kind: "pm_get_order", http_status: Some(status), payload: Payload::Json(body.clone()), size: 4096 }); }
}

/// Raw Kalshi FOK no-fill reply (status + body): HTTP 409, or HTTP 201 without an order id, etc.
#[inline]
pub fn kalshi_fok_nofill(status: u16, body: &Value) {
    if let Some(c) = capture() { c.submit(Event { ts_ms: now_ms(), venue: "kalshi", kind: "kalshi_fok_nofill", http_status: Some(status), payload: Payload::Json(body.clone()), size: 4096 }); }
}

/// Classify a Kalshi create reply for a fill-or-kill order; true when it is a no-fill shape worth capturing.
/// Only called behind the enabled() check.
pub fn is_kalshi_fok_nofill(tif: &str, status: u16, body: &Value) -> bool {
    if tif != "fill_or_kill" { return false; }
    if status == 409 { return true; }
    if status == 201 {
        let id = body.get("order_id");
        let no_id = matches!(id, None | Some(Value::Null)) || id.and_then(|x| x.as_str()) == Some("");
        let zero_fill = body.get("fill_count").map_or(false, |f| crate::live::common::fv(Some(f), f64::NAN) == 0.0);
        return no_id || zero_fill;
    }
    false
}

fn clip(raw: &[u8]) -> Vec<u8> { raw[..raw.len().min(MAX_PAYLOAD)].to_vec() }

impl Capture {
    /// Start a writer thread appending to `path`. Independent of the global env-controlled instance (used by tests).
    pub fn start(path: std::path::PathBuf, cap: usize, max_lines: u64, max_bytes: u64) -> std::io::Result<Capture> {
        let (tx, rx) = sync_channel::<Event>(cap.max(1));
        let queued = std::sync::Arc::new(AtomicU64::new(0));
        let q2 = queued.clone();
        std::thread::Builder::new().name("pmr-wire-capture".into()).spawn(move || {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).append(true);
            #[cfg(unix)]
            { use std::os::unix::fs::OpenOptionsExt; opts.mode(0o600); }
            let mut f = match opts.open(&path) { Ok(f) => f, Err(_) => { while rx.recv().is_ok() {} return; } };
            #[cfg(unix)]
            { use std::os::unix::fs::PermissionsExt; let _ = f.set_permissions(std::fs::Permissions::from_mode(0o600)); }
            let (mut lines, mut bytes, mut stopped) = (0u64, 0u64, false);
            while let Ok(ev) = rx.recv() {
                q2.fetch_sub(ev.size.min(q2.load(Ordering::Relaxed)), Ordering::Relaxed);
                if stopped { continue; } // keep draining so producers never see a disconnected channel
                let line = render(&ev);
                let n = line.len() as u64 + 1;
                if lines >= max_lines || bytes + n > max_bytes { stopped = true; continue; }
                if f.write_all(line.as_bytes()).and_then(|_| f.write_all(b"\n")).is_err() { stopped = true; continue; }
                lines += 1; bytes += n;
            }
        })?;
        Ok(Capture { tx, queued_bytes: queued, dropped: AtomicU64::new(0) })
    }

    fn submit(&self, ev: Event) {
        // Bound memory if the writer stalls: at most the queue capacity in events and ~16 MiB queued.
        if self.queued_bytes.load(Ordering::Relaxed) > MAX_QUEUED_BYTES { self.dropped.fetch_add(1, Ordering::Relaxed); return; }
        let size = ev.size;
        match self.tx.try_send(ev) {
            Ok(()) => { self.queued_bytes.fetch_add(size, Ordering::Relaxed); }
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => { self.dropped.fetch_add(1, Ordering::Relaxed); }
        }
    }

    /// Test hook: submit a raw frame to this instance.
    pub fn submit_raw_for_test(&self, raw: &[u8]) { let b = clip(raw); let n = b.len() as u64; self.submit(Event { ts_ms: now_ms(), venue: "polymarket_us", kind: "pm_ws_private", http_status: None, payload: Payload::Raw(b), size: n }); }
    pub fn submit_json_for_test(&self, venue: &'static str, kind: &'static str, status: u16, body: &Value) { self.submit(Event { ts_ms: now_ms(), venue, kind, http_status: Some(status), payload: Payload::Json(body.clone()), size: 4096 }); }
    pub fn dropped(&self) -> u64 { self.dropped.load(Ordering::Relaxed) }
}

fn sensitive(k: &str) -> bool {
    let n = k.to_ascii_lowercase().replace('-', "_");
    SENSITIVE.iter().any(|s| *s == n)
}

/// Recursively replace sensitive keys with "[REDACTED]".
pub fn redact(v: &mut Value) {
    match v {
        Value::Object(m) => {
            for (k, val) in m.iter_mut() {
                if sensitive(k) { *val = Value::String("[REDACTED]".into()); } else { redact(val); }
            }
        }
        Value::Array(a) => { for x in a { redact(x); } }
        _ => {}
    }
}

fn render(ev: &Event) -> String {
    let mut payload = match &ev.payload {
        Payload::Json(v) => v.clone(),
        Payload::Raw(b) => match serde_json::from_slice::<Value>(b) {
            Ok(v) => v,
            Err(_) => {
                // Not JSON: keep the text only if it cannot carry key/value secrets; otherwise drop it.
                let t = String::from_utf8_lossy(b).into_owned();
                let lt = t.to_ascii_lowercase();
                if SENSITIVE.iter().any(|s| lt.contains(s)) { Value::String("[UNPARSED REDACTED]".into()) } else { Value::String(t) }
            }
        },
    };
    redact(&mut payload);
    let mut m = Map::new();
    m.insert("ts_ms".into(), json!(ev.ts_ms));
    m.insert("venue".into(), json!(ev.venue));
    m.insert("kind".into(), json!(ev.kind));
    if let Some(s) = ev.http_status { m.insert("http_status".into(), json!(s)); }
    m.insert(if ev.kind == "pm_ws_private" { "payload" } else { "body" }.into(), payload);
    Value::Object(m).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    fn tmp(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("pmr-wirecap-{}-{}-{}", tag, std::process::id(), crate::orders::new_cid("")));
        std::fs::create_dir_all(&p).unwrap();
        p
    }
    fn read_lines(path: &PathBuf) -> Vec<Value> {
        std::fs::read_to_string(path).unwrap_or_default().lines().filter_map(|l| serde_json::from_str(l).ok()).collect()
    }
    fn wait_lines(path: &PathBuf, n: usize) -> Vec<Value> {
        let t0 = Instant::now();
        loop {
            let lines = read_lines(path);
            if lines.len() >= n || t0.elapsed() > Duration::from_secs(5) { return lines; }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn spawn_child(test: &str, path: &PathBuf, env: Option<&str>) -> std::process::Output {
        let mut c = std::process::Command::new(std::env::current_exe().unwrap());
        c.args(["--exact", test, "--nocapture"]).env("WIRECAP_CHILD_MODE", "1").env("WIRECAP_CHILD_PATH", path);
        match env { Some(v) => { c.env(ENV_PATH, v); } None => { c.env_remove(ENV_PATH); } }
        c.output().unwrap()
    }
    fn child() -> Option<PathBuf> {
        if std::env::var_os("WIRECAP_CHILD_MODE").is_some() { std::env::var_os("WIRECAP_CHILD_PATH").map(PathBuf::from) } else { None }
    }

    #[test]
    fn wirecap_disabled_by_default_creates_no_file() {
        if let Some(p) = child() {
            assert!(!enabled(), "capture must be disabled when PMR_WIRE_CAPTURE_PATH is unset");
            pm_ws_private(br#"{"orderSubscriptionSnapshot":{"orders":[]}}"#);
            pm_get_order(200, &json!({"order": {"id": "x"}}));
            kalshi_fok_nofill(409, &json!({"error": {"code": "fill_or_kill_insufficient_resting_volume"}}));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!p.exists(), "no capture file may be created when disabled");
            return;
        }
        let p = tmp("off").join("cap.jsonl");
        let out = spawn_child("wire_capture::tests::wirecap_disabled_by_default_creates_no_file", &p, None);
        assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(!p.exists());
    }

    #[test]
    fn wirecap_empty_env_is_disabled() {
        if child().is_some() { assert!(!enabled(), "empty PMR_WIRE_CAPTURE_PATH must be disabled"); return; }
        let p = tmp("empty").join("cap.jsonl");
        let out = spawn_child("wire_capture::tests::wirecap_empty_env_is_disabled", &p, Some(""));
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stdout));
        assert!(!p.exists());
    }

    #[test]
    fn wirecap_captures_three_kinds_redacted_0600() {
        if let Some(p) = child() {
            assert!(enabled());
            pm_ws_private(br#"{"orderSubscriptionUpdate":{"execution":{"type":"EXECUTION_TYPE_CANCELED","order":{"id":"oa","quantity":2,"leavesQuantity":0,"state":"ORDER_STATE_CANCELED"}}}}"#);
            pm_get_order(200, &json!({"order": {"id": "oa", "state": "ORDER_STATE_CANCELED", "cumQuantity": 0}, "apiKey": "LEAK1"}));
            kalshi_fok_nofill(409, &json!({"error": {"code": "fill_or_kill_insufficient_resting_volume"}, "signature": "LEAK2"}));
            let lines = wait_lines(&p, 3);
            assert_eq!(lines.len(), 3, "{lines:?}");
            let kinds: Vec<&str> = lines.iter().map(|l| l["kind"].as_str().unwrap()).collect();
            for k in ["pm_ws_private", "pm_get_order", "kalshi_fok_nofill"] { assert!(kinds.contains(&k), "{k} missing: {kinds:?}"); }
            for l in &lines {
                assert!(l["ts_ms"].as_u64().unwrap() > 0);
                assert!(l.as_object().unwrap().keys().all(|k| ["ts_ms", "venue", "kind", "http_status", "payload", "body"].contains(&k.as_str())), "{l}");
            }
            let ws = lines.iter().find(|l| l["kind"] == "pm_ws_private").unwrap();
            assert_eq!(ws["venue"], "polymarket_us");
            assert_eq!(ws["payload"]["orderSubscriptionUpdate"]["execution"]["type"], "EXECUTION_TYPE_CANCELED");
            assert!(ws.get("http_status").is_none());
            let g = lines.iter().find(|l| l["kind"] == "pm_get_order").unwrap();
            assert_eq!(g["http_status"], 200);
            assert_eq!(g["body"]["apiKey"], "[REDACTED]");
            assert_eq!(g["body"]["order"]["id"], "oa");
            let k = lines.iter().find(|l| l["kind"] == "kalshi_fok_nofill").unwrap();
            assert_eq!(k["venue"], "kalshi");
            assert_eq!(k["http_status"], 409);
            assert_eq!(k["body"]["signature"], "[REDACTED]");
            let txt = std::fs::read_to_string(&p).unwrap();
            assert!(!txt.contains("LEAK1") && !txt.contains("LEAK2"), "secret leaked");
            #[cfg(unix)]
            { use std::os::unix::fs::PermissionsExt; assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600); }
            return;
        }
        let p = tmp("on").join("cap.jsonl");
        let out = spawn_child("wire_capture::tests::wirecap_captures_three_kinds_redacted_0600", &p, Some(p.to_str().unwrap()));
        assert!(out.status.success(), "{}\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    }

    #[test]
    fn wirecap_redacts_sensitive_keys_recursively() {
        let mut v = json!({
            "Signature": "aaa", "order_id": "keep",
            "nested": {"api_key": "bbb", "APIKEY": "ccc", "list": [{"Authorization": "ddd"}, {"token": "eee", "ok": 1}], "Private-Key": "fff"},
            "secret": {"deep": "ggg"}, "passphrase": "hhh", "private_key": "iii"
        });
        redact(&mut v);
        assert_eq!(v["Signature"], "[REDACTED]");
        assert_eq!(v["nested"]["api_key"], "[REDACTED]");
        assert_eq!(v["nested"]["APIKEY"], "[REDACTED]");
        assert_eq!(v["nested"]["list"][0]["Authorization"], "[REDACTED]");
        assert_eq!(v["nested"]["list"][1]["token"], "[REDACTED]");
        assert_eq!(v["nested"]["list"][1]["ok"], 1);
        assert_eq!(v["nested"]["Private-Key"], "[REDACTED]");
        assert_eq!(v["secret"], "[REDACTED]");
        assert_eq!(v["passphrase"], "[REDACTED]");
        assert_eq!(v["private_key"], "[REDACTED]");
        assert_eq!(v["order_id"], "keep");
        let s = v.to_string();
        for leak in ["aaa", "bbb", "ccc", "ddd", "eee", "fff", "ggg", "hhh", "iii"] { assert!(!s.contains(leak), "{leak} in {s}"); }
        // unparsable text mentioning a sensitive word is dropped entirely
        let ev = Event { ts_ms: 1, venue: "polymarket_us", kind: "pm_ws_private", http_status: None, payload: Payload::Raw(b"token=abc".to_vec()), size: 9 };
        let line: Value = serde_json::from_str(&render(&ev)).unwrap();
        assert_eq!(line["payload"], "[UNPARSED REDACTED]");
    }

    #[test]
    fn wirecap_line_and_byte_caps_stop_writing() {
        let dir = tmp("cap");
        let p = dir.join("lines.jsonl");
        let c = Capture::start(p.clone(), QUEUE_CAP, 5, MAX_BYTES).unwrap();
        for i in 0..20 { c.submit_json_for_test("kalshi", "kalshi_fok_nofill", 409, &json!({"i": i})); }
        wait_lines(&p, 5);
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(read_lines(&p).len(), 5, "must stop after the line cap");

        let p2 = dir.join("bytes.jsonl");
        let c2 = Capture::start(p2.clone(), QUEUE_CAP, MAX_LINES, 400).unwrap();
        for i in 0..20 { c2.submit_json_for_test("kalshi", "kalshi_fok_nofill", 409, &json!({"i": i, "pad": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"})); }
        std::thread::sleep(Duration::from_millis(300));
        let sz = std::fs::metadata(&p2).unwrap().len();
        assert!(sz > 0 && sz <= 400, "byte cap not respected: {sz}");
    }

    #[test]
    fn wirecap_try_send_never_blocks_when_queue_full() {
        // Reader held (never receives): once the 2 slots fill, every further submit must return at once and drop.
        let (tx, rx) = sync_channel::<Event>(2);
        let c = Capture { tx, queued_bytes: std::sync::Arc::new(AtomicU64::new(0)), dropped: AtomicU64::new(0) };
        let t0 = Instant::now();
        for _ in 0..1000 { c.submit_raw_for_test(br#"{"a":1}"#); }
        assert!(t0.elapsed() < Duration::from_secs(2), "submit blocked");
        assert_eq!(c.dropped(), 998);
        drop(rx);
        c.submit_raw_for_test(br#"{"a":1}"#);
        assert_eq!(c.dropped(), 999, "disconnected writer must drop, not panic");
    }

    #[test]
    fn wirecap_kalshi_nofill_classification() {
        assert!(is_kalshi_fok_nofill("fill_or_kill", 409, &json!({"error": {"code": "fill_or_kill_insufficient_resting_volume"}})));
        assert!(is_kalshi_fok_nofill("fill_or_kill", 201, &json!({"status": "canceled", "fill_count": "0.00", "remaining_count": "2.00"})));
        assert!(is_kalshi_fok_nofill("fill_or_kill", 201, &json!({"order_id": "k1", "fill_count": 0, "remaining_count": 2})));
        assert!(!is_kalshi_fok_nofill("fill_or_kill", 201, &json!({"order_id": "k1", "fill_count": 2, "remaining_count": 0})));
        assert!(!is_kalshi_fok_nofill("immediate_or_cancel", 409, &json!({})));
    }
}
