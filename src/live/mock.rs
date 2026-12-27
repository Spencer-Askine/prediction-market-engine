//! Local mock venue servers (plain HTTP/1.1 over loopback TCP, keep-alive) for tests and the order-latency bench.
//! Each server verifies the Ed25519 request signature (ts + METHOD + path without query) against the test public key,
//! serves scripted responses per route, can delay, hang (to exercise the client timeout) or drop the connection,
//! and records every request. Test/bench builds only (cfg(test) or feature "mock").
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub enum Reply { Json(u16, String), Delay(u64, Box<Reply>), Hang(u64), Drop, Chunked(u16, String) }

pub type Hook = Arc<dyn Fn(&Req) + Send + Sync>;
/// prefix: exact path (query ignored), or a prefix ending in '*'
pub struct Route { pub method: String, pub prefix: String, pub queue: VecDeque<Reply>, pub default: Option<Reply>, pub hook: Option<Hook> }

#[derive(Clone, Debug)]
pub struct Req { pub method: String, pub path: String, pub headers: Vec<(String, String)>, pub body: String, pub sig_ok: Option<bool>, pub conn: u32, pub at: Instant }
impl Req { pub fn header(&self, k: &str) -> Option<&str> { self.headers.iter().find(|(a, _)| a.eq_ignore_ascii_case(k)).map(|(_, v)| v.as_str()) } }

pub struct MockState { pub routes: Vec<Route>, pub log: Vec<Req>, pub verify: Option<(ed25519_dalek::VerifyingKey, &'static str, &'static str)> }

pub struct MockServer { pub addr: SocketAddr, pub st: Arc<Mutex<MockState>>, stop: Arc<AtomicBool>, pub conns: Arc<AtomicU32> }

impl MockServer {
    /// verify = (public key, timestamp header, signature header)
    pub fn start(verify: Option<(ed25519_dalek::VerifyingKey, &'static str, &'static str)>) -> MockServer {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let st = Arc::new(Mutex::new(MockState { routes: vec![], log: vec![], verify }));
        let stop = Arc::new(AtomicBool::new(false));
        let conns = Arc::new(AtomicU32::new(0));
        let (st2, stop2, c2) = (st.clone(), stop.clone(), conns.clone());
        std::thread::spawn(move || {
            for s in l.incoming() {
                if stop2.load(Ordering::SeqCst) { break; }
                let s = match s { Ok(s) => s, Err(_) => continue };
                let n = c2.fetch_add(1, Ordering::SeqCst) + 1;
                let st3 = st2.clone();
                std::thread::spawn(move || serve(s, st3, n));
            }
        });
        MockServer { addr, st, stop, conns }
    }
    pub fn route(&self, method: &str, prefix: &str, replies: Vec<Reply>) { self.route_full(method, prefix, replies, None, None) }
    pub fn route_full(&self, method: &str, prefix: &str, replies: Vec<Reply>, default: Option<Reply>, hook: Option<Hook>) {
        self.st.lock().unwrap().routes.push(Route { method: method.into(), prefix: prefix.into(), queue: replies.into(), default, hook });
    }
    pub fn clear(&self) { let mut s = self.st.lock().unwrap(); s.routes.clear(); s.log.clear(); }
    pub fn log(&self) -> Vec<Req> { self.st.lock().unwrap().log.clone() }
    pub fn count(&self, method: &str, prefix: &str) -> usize { self.log().iter().filter(|r| r.method == method && r.path.starts_with(prefix)).count() }
}
impl Drop for MockServer { fn drop(&mut self) { self.stop.store(true, Ordering::SeqCst); let _ = TcpStream::connect(self.addr); } }

pub fn json_reply(status: u16, v: serde_json::Value) -> Reply { Reply::Json(status, v.to_string()) }

fn serve(mut s: TcpStream, st: Arc<Mutex<MockState>>, conn: u32) {
    let _ = s.set_nodelay(true);
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let hend = loop {
            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break p; }
            match s.read(&mut tmp) { Ok(0) | Err(_) => return, Ok(n) => buf.extend_from_slice(&tmp[..n]) }
        };
        let head = String::from_utf8_lossy(&buf[..hend]).to_string();
        let mut lines = head.split("\r\n");
        let first = lines.next().unwrap_or("");
        let mut it = first.split(' ');
        let method = it.next().unwrap_or("").to_string();
        let path = it.next().unwrap_or("").to_string();
        let headers: Vec<(String, String)> = lines.filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))).collect();
        let clen = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.parse::<usize>().ok()).unwrap_or(0);
        while buf.len() < hend + 4 + clen { match s.read(&mut tmp) { Ok(0) | Err(_) => return, Ok(n) => buf.extend_from_slice(&tmp[..n]) } }
        let body = String::from_utf8_lossy(&buf[hend + 4..hend + 4 + clen]).to_string();
        buf.drain(..hend + 4 + clen);
        let (reply, hook, sig_ok) = {
            let mut g = st.lock().unwrap();
            let sig_ok = g.verify.as_ref().and_then(|(vk, th, sh)| {
                let ts = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(th)).map(|x| x.1.clone())?;
                let sig = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(sh)).map(|x| x.1.clone())?;
                use base64::Engine as _;
                let raw = base64::engine::general_purpose::STANDARD.decode(sig).ok()?;
                let sig = ed25519_dalek::Signature::from_slice(&raw).ok()?;
                let msg = format!("{}{}{}", ts, method, path.split('?').next().unwrap_or(""));
                Some(vk.verify_strict(msg.as_bytes(), &sig).is_ok())
            });
            let req = Req { method: method.clone(), path: path.clone(), headers: headers.clone(), body, sig_ok, conn, at: Instant::now() };
            let p = path.split('?').next().unwrap_or("").to_string();
            let mut found: Option<(Reply, Option<Hook>)> = None;
            for r in g.routes.iter_mut() {
                let hit = match r.prefix.strip_suffix('*') { Some(pre) => p.starts_with(pre), None => p == r.prefix };
                if r.method == method && hit {
                    if let Some(x) = r.queue.pop_front().or_else(|| r.default.clone()) { found = Some((x, r.hook.clone())); break; }
                }
            }
            g.log.push(req.clone());
            let (rep, hook) = found.unwrap_or((Reply::Json(599, format!("{{\"_raw\": \"no mock route for {} {}\"}}", method, p)), None));
            (rep, hook.map(|h| (h, req)), sig_ok)
        };
        if let Some((h, req)) = hook { h(&req); }
        let reply = if sig_ok == Some(false) { Reply::Json(401, "{\"error\": {\"code\": \"signature_invalid\"}}".into()) } else { reply };
        if !write_reply(&mut s, reply) { return; }
    }
}

fn write_reply(s: &mut TcpStream, r: Reply) -> bool {
    match r {
        Reply::Json(code, b) => s.write_all(format!("HTTP/1.1 {} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nDate: {}\r\n\r\n{}", code, b.len(), http_now(), b).as_bytes()).is_ok(),
        Reply::Chunked(code, b) => {
            let (a, c) = b.split_at(b.len() / 2);
            s.write_all(format!("HTTP/1.1 {} X\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n", code, a.len(), a, c.len(), c).as_bytes()).is_ok()
        }
        Reply::Delay(ms, inner) => { std::thread::sleep(Duration::from_millis(ms)); write_reply(s, *inner) }
        Reply::Hang(ms) => { std::thread::sleep(Duration::from_millis(ms)); false }
        Reply::Drop => false,
    }
}

/// RFC 7231 date for now (the client's clock-skew check reads it)
pub fn http_now() -> String {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    let (days, rem) = (t.div_euclid(86400), t.rem_euclid(86400));
    let z = days + 719468; let era = z.div_euclid(146097); let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153; let d = doy - (153 * mp + 2) / 5 + 1; let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    let wd = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][days.rem_euclid(7) as usize];
    let mn = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][(m - 1) as usize];
    format!("{}, {:02} {} {} {:02}:{:02}:{:02} GMT", wd, d, mn, y, rem / 3600, rem % 3600 / 60, rem % 60)
}
