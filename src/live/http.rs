//! Keep-alive HTTP/1.1 client for the order path (orders/keepalive.py): one TLS connection per host, reused while
//! idle < keepalive_idle_s; TCP_NODELAY; a hard per-request deadline (http_timeout_s, 2.5 s in config).
//! A dropped reused connection is retried on a fresh one ONLY for GET (safe to repeat) and only when no response
//! byte arrived. POST/DELETE failures surface as NetErr, which the clients treat as an AMBIGUOUS outcome (lookup,
//! never a resend). Hosts are allow-listed per client; the international CLOB can never be reached.
//!
//! The TLS path exists only in builds with the cargo feature "live". Test builds can redirect a venue host to a
//! plain-TCP local mock server (redirect_plain, cfg(test) / feature "mock" only): the request bytes, keep-alive
//! reuse, timeouts and response parsing are the same code the live build runs.
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct Resp { pub status: u16, pub body: Value, pub date: Option<String>, pub retry_after: Option<String> }
impl Resp { pub fn new(status: u16, body: Value) -> Resp { Resp { status, body, date: None, retry_after: None } } }

#[derive(Clone, Debug, PartialEq)]
pub struct NetErr(pub String);

pub trait Transport {
    /// One request. headers are extra header lines (auth, Idempotency-Key). body is raw JSON bytes.
    fn call(&mut self, method: &str, host: &str, path_q: &str, headers: &[(String, String)], body: Option<&[u8]>, timeout_s: f64) -> Result<Resp, NetErr>;
    /// Open (or keep open) the connection to host ahead of the first order.
    fn warm(&mut self, _host: &str, _timeout_s: f64) -> Result<(), NetErr> { Ok(()) }
    /// leg_dispatch "concurrent": write one request's bytes now and read its reply later with finish(). Only one
    /// request may be pending per transport. Transports without it return Err and the caller uses call().
    fn begin(&mut self, _method: &str, _host: &str, _path_q: &str, _headers: &[(String, String)], _body: Option<&[u8]>, _timeout_s: f64) -> Result<(), NetErr> { Err(NetErr("begin unsupported".into())) }
    /// Read the reply of the request begin() wrote (same deadline). A failure is an AMBIGUOUS outcome, never resent.
    fn finish(&mut self) -> Result<Resp, NetErr> { Err(NetErr("nothing pending".into())) }
    fn can_begin(&self) -> bool { false }
}

enum Stream {
    #[cfg(feature = "live")]
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
    Plain(TcpStream),
}
impl Stream {
    fn tcp(&self) -> &TcpStream { match self { #[cfg(feature = "live")] Stream::Tls(s) => s.get_ref(), Stream::Plain(s) => s } }
}
impl Read for Stream {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> { match self { #[cfg(feature = "live")] Stream::Tls(s) => s.read(b), Stream::Plain(s) => s.read(b) } }
}
impl Write for Stream {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { match self { #[cfg(feature = "live")] Stream::Tls(s) => s.write(b), Stream::Plain(s) => s.write(b) } }
    fn flush(&mut self) -> std::io::Result<()> { match self { #[cfg(feature = "live")] Stream::Tls(s) => s.flush(), Stream::Plain(s) => s.flush() } }
}

struct Conn { s: Stream, last: Instant }

pub struct KeepAlive {
    allowed: Vec<&'static str>,
    conns: HashMap<String, Conn>,
    idle_s: f64,
    ua: &'static str,
    #[cfg(feature = "live")] tls: std::sync::Arc<rustls::ClientConfig>,
    redirect: HashMap<String, SocketAddr>,
    #[cfg(feature = "live")] dns_cache: HashMap<String, Vec<SocketAddr>>,
    buf: Vec<u8>,
    pending: Option<(String, Conn, Instant)>,
    pub opened: u32,
    pub reused: u32,
}

const FORBIDDEN: [&str; 2] = ["clob.polymarket.com", "polymarket.com"];

impl KeepAlive {
    pub fn new(allowed: Vec<&'static str>, ua: &'static str, idle_s: f64) -> KeepAlive {
        for h in &allowed { assert!(!FORBIDDEN.contains(h), "forbidden host"); }
        #[cfg(feature = "live")]
        let tls = {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let mut c = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions().expect("tls versions").with_root_certificates(roots).with_no_client_auth();
            c.alpn_protocols = vec![b"http/1.1".to_vec()];
            std::sync::Arc::new(c)
        };
        KeepAlive { allowed, conns: HashMap::new(), idle_s, ua, #[cfg(feature = "live")] tls, redirect: HashMap::new(), #[cfg(feature = "live")] dns_cache: HashMap::new(), buf: Vec::with_capacity(16384), pending: None, opened: 0, reused: 0 }
    }
    /// Test/bench only: send this host's requests over plain TCP to a local mock server.
    #[cfg(any(test, feature = "mock"))]
    pub fn redirect_plain(&mut self, host: &str, addr: SocketAddr) {
        assert!(addr.ip().is_loopback(), "mock redirects are loopback only");
        self.redirect.insert(host.to_string(), addr);
    }
    pub fn close(&mut self) { self.conns.clear(); }

    fn open(&mut self, host: &str, deadline: Instant) -> Result<Conn, NetErr> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() { return Err(NetErr("timeout before connect".into())); }
        if let Some(a) = self.redirect.get(host).copied() {
            let t = TcpStream::connect_timeout(&a, left).map_err(|e| NetErr(format!("connect: {}", e.kind())))?;
            let _ = t.set_nodelay(true);
            self.opened += 1;
            return Ok(Conn { s: Stream::Plain(t), last: Instant::now() });
        }
        #[cfg(feature = "live")]
        {
            let mut try_cached = self.dns_cache.get(host).cloned();
            let mut last_err = NetErr("dns: no address".into());
            for pass in 0..2 {
                let addrs = match try_cached.take() {
                    Some(a) if !a.is_empty() => a,
                    _ => {
                        let resolved: Vec<SocketAddr> = (host, 443u16).to_socket_addrs().map_err(|e| NetErr(format!("dns: {}", e.kind())))?.collect();
                        if resolved.is_empty() { return Err(NetErr("dns: no address".into())); }
                        self.dns_cache.insert(host.to_string(), resolved.clone());
                        resolved
                    }
                };
                for a in addrs {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() { return Err(last_err); }
                    match TcpStream::connect_timeout(&a, left) {
                        Ok(t) => {
                            let _ = t.set_nodelay(true);
                            let name = rustls::pki_types::ServerName::try_from(host.to_string()).map_err(|_| NetErr("bad server name".into()))?;
                            let cc = rustls::ClientConnection::new(self.tls.clone(), name).map_err(|e| NetErr(format!("tls: {}", e)))?;
                            let mut s = rustls::StreamOwned::new(cc, t);
                            let left = deadline.saturating_duration_since(Instant::now()).max(Duration::from_millis(1));
                            let _ = s.sock.set_read_timeout(Some(left)); let _ = s.sock.set_write_timeout(Some(left));
                            while s.conn.is_handshaking() { s.conn.complete_io(&mut s.sock).map_err(|e| NetErr(format!("tls handshake: {}", e.kind())))?; }
                            self.opened += 1;
                            return Ok(Conn { s: Stream::Tls(Box::new(s)), last: Instant::now() });
                        }
                        Err(e) => last_err = NetErr(format!("connect: {}", e.kind())),
                    }
                }
                if pass == 0 {
                    // Cached addresses all failed; force a fresh DNS resolution on pass 1
                    self.dns_cache.remove(host);
                }
            }
            Err(last_err)
        }
        #[cfg(not(feature = "live"))]
        { let _ = ToSocketAddrs::to_socket_addrs(&("localhost", 0u16)); Err(NetErr(format!("this build has no live order path (cargo feature \"live\"); refusing to connect to {}", host))) }
    }

    fn once(&mut self, c: &mut Conn, req: &[u8], deadline: Instant, got_bytes: &mut bool) -> Result<(Resp, bool), NetErr> {
        Self::write_req(c, req, deadline)?;
        self.read_resp(c, deadline, got_bytes)
    }
    fn write_req(c: &mut Conn, req: &[u8], deadline: Instant) -> Result<(), NetErr> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() { return Err(NetErr("timeout".into())); }
        let _ = c.s.tcp().set_read_timeout(Some(left)); let _ = c.s.tcp().set_write_timeout(Some(left));
        c.s.write_all(req).map_err(|e| NetErr(format!("send: {}", e.kind())))?;
        c.s.flush().map_err(|e| NetErr(format!("send: {}", e.kind())))?;
        Ok(())
    }
    fn read_resp(&mut self, c: &mut Conn, deadline: Instant, got_bytes: &mut bool) -> Result<(Resp, bool), NetErr> {
        let set_to = |c: &Conn| -> Result<(), NetErr> {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() { return Err(NetErr("timeout".into())); }
            let _ = c.s.tcp().set_read_timeout(Some(left)); let _ = c.s.tcp().set_write_timeout(Some(left)); Ok(())
        };
        self.buf.clear();
        let mut tmp = [0u8; 8192];
        // headers
        let hend = loop {
            if let Some(p) = find(&self.buf, b"\r\n\r\n") { break p; }
            set_to(c)?;
            let n = c.s.read(&mut tmp).map_err(|e| NetErr(if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) { "timeout".into() } else { format!("recv: {}", e.kind()) }))?;
            if n == 0 { return Err(NetErr("connection closed".into())); }
            *got_bytes = true;
            self.buf.extend_from_slice(&tmp[..n]);
            if self.buf.len() > 1 << 20 { return Err(NetErr("response head too large".into())); }
        };
        let head = std::str::from_utf8(&self.buf[..hend]).map_err(|_| NetErr("bad response head".into()))?.to_string();
        let mut lines = head.split("\r\n");
        let status: u16 = lines.next().and_then(|l| l.split(' ').nth(1)).and_then(|s| s.parse().ok()).ok_or_else(|| NetErr("bad status line".into()))?;
        let (mut clen, mut chunked, mut close, mut date, mut retry_after) = (None, false, false, None, None);
        for l in lines {
            if let Some((k, v)) = l.split_once(':') {
                let k = k.trim().to_ascii_lowercase(); let v = v.trim();
                match k.as_str() {
                    "content-length" => clen = v.parse::<usize>().ok(),
                    "transfer-encoding" => chunked = v.to_ascii_lowercase().contains("chunked"),
                    "connection" => close = v.eq_ignore_ascii_case("close"),
                    "date" => date = Some(v.to_string()),
                    "retry-after" => retry_after = Some(v.to_string()),
                    _ => {}
                }
            }
        }
        let mut rest: Vec<u8> = self.buf[hend + 4..].to_vec();
        let body: Vec<u8> = if chunked {
            let mut out = Vec::new();
            loop {
                // need a full size line
                let le = loop { if let Some(p) = find(&rest, b"\r\n") { break p; } set_to(c)?; let n = c.s.read(&mut tmp).map_err(|e| NetErr(format!("recv: {}", e.kind())))?; if n == 0 { return Err(NetErr("closed mid-body".into())); } rest.extend_from_slice(&tmp[..n]); };
                let sz = usize::from_str_radix(std::str::from_utf8(&rest[..le]).unwrap_or("").split(';').next().unwrap_or("").trim(), 16).map_err(|_| NetErr("bad chunk size".into()))?;
                while rest.len() < le + 2 + sz + 2 { set_to(c)?; let n = c.s.read(&mut tmp).map_err(|e| NetErr(format!("recv: {}", e.kind())))?; if n == 0 { return Err(NetErr("closed mid-body".into())); } rest.extend_from_slice(&tmp[..n]); }
                if sz == 0 { break; }
                out.extend_from_slice(&rest[le + 2..le + 2 + sz]);
                rest.drain(..le + 2 + sz + 2);
            }
            out
        } else if let Some(n) = clen {
            while rest.len() < n { set_to(c)?; let k = c.s.read(&mut tmp).map_err(|e| NetErr(format!("recv: {}", e.kind())))?; if k == 0 { return Err(NetErr("closed mid-body".into())); } rest.extend_from_slice(&tmp[..k]); }
            rest.truncate(n); rest
        } else if status == 204 || status == 304 { Vec::new() } else {
            // read to close
            loop { set_to(c)?; match c.s.read(&mut tmp) { Ok(0) => break, Ok(k) => rest.extend_from_slice(&tmp[..k]), Err(_) => break } }
            close = true; rest
        };
        let txt = String::from_utf8_lossy(&body);
        let v = if txt.trim().is_empty() { Value::Object(Default::default()) } else {
            serde_json::from_str::<Value>(&txt).unwrap_or_else(|_| { let mut m = serde_json::Map::new(); m.insert("_raw".into(), Value::String(txt.chars().take(200).collect())); Value::Object(m) })
        };
        Ok((Resp { status, body: v, date, retry_after }, close))
    }
}

fn find(h: &[u8], n: &[u8]) -> Option<usize> { h.windows(n.len()).position(|w| w == n) }

impl KeepAlive {
    fn build_req(&self, method: &str, host: &str, path_q: &str, headers: &[(String, String)], body: Option<&[u8]>) -> Vec<u8> {
        let mut req = Vec::with_capacity(512 + body.map_or(0, |b| b.len()));
        let _ = write!(req, "{} {} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nUser-Agent: {}\r\nConnection: keep-alive\r\n", method, path_q, host, self.ua);
        for (k, v) in headers { let _ = write!(req, "{}: {}\r\n", k, v); }
        match body {
            Some(b) => { let _ = write!(req, "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n", b.len()); req.extend_from_slice(b); }
            None => { if method != "GET" { req.extend_from_slice(b"Content-Length: 0\r\n"); } req.extend_from_slice(b"\r\n"); }
        }
        req
    }
}

impl KeepAlive {
    fn conn_alive(c: &Conn) -> bool {
        let t = c.s.tcp();
        if t.set_nonblocking(true).is_err() { return false; }
        let mut b = [0u8; 1];
        let alive = matches!(t.peek(&mut b), Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock);
        let _ = t.set_nonblocking(false);
        alive
    }
}

impl Transport for KeepAlive {
    fn can_begin(&self) -> bool { true }
    fn begin(&mut self, method: &str, host: &str, path_q: &str, headers: &[(String, String)], body: Option<&[u8]>, timeout_s: f64) -> Result<(), NetErr> {
        if FORBIDDEN.contains(&host) || !self.allowed.contains(&host) { return Err(NetErr(format!("refusing host {}", host))); }
        if self.pending.is_some() { return Err(NetErr("a request is already pending".into())); }
        let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(0.001));
        let req = self.build_req(method, host, path_q, headers, body);
        let mut conn = match self.conns.remove(host) {
            Some(c) if c.last.elapsed().as_secs_f64() < self.idle_s && Self::conn_alive(&c) => { self.reused += 1; c }
            _ => self.open(host, deadline)?,
        };
        Self::write_req(&mut conn, &req, deadline)?;
        self.pending = Some((host.to_string(), conn, deadline));
        Ok(())
    }
    fn finish(&mut self) -> Result<Resp, NetErr> {
        let (host, mut conn, deadline) = self.pending.take().ok_or_else(|| NetErr("nothing pending".into()))?;
        let mut got = false;
        let (resp, close) = self.read_resp(&mut conn, deadline, &mut got)?;
        if !close { conn.last = Instant::now(); self.conns.insert(host, conn); }
        Ok(resp)
    }
    fn call(&mut self, method: &str, host: &str, path_q: &str, headers: &[(String, String)], body: Option<&[u8]>, timeout_s: f64) -> Result<Resp, NetErr> {
        if FORBIDDEN.contains(&host) || !self.allowed.contains(&host) { return Err(NetErr(format!("refusing host {}", host))); }
        let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(0.001));
        let req = self.build_req(method, host, path_q, headers, body);
        let mut reused = false;
        let mut conn = match self.conns.remove(host) {
            Some(c) if c.last.elapsed().as_secs_f64() < self.idle_s && Self::conn_alive(&c) => { reused = true; self.reused += 1; c }
            _ => self.open(host, deadline)?,
        };
        let mut got = false;
        let r = self.once(&mut conn, &req, deadline, &mut got);
        let r = match r {
            Err(e) if reused && method == "GET" && !got && e.0 != "timeout" => {
                let mut c2 = self.open(host, deadline)?; got = false;
                let r2 = self.once(&mut c2, &req, deadline, &mut got);
                conn = c2; r2
            }
            other => other,
        };
        match r {
            Ok((resp, close)) => { if !close { conn.last = Instant::now(); self.conns.insert(host.to_string(), conn); } Ok(resp) }
            Err(e) => Err(e),
        }
    }
    fn warm(&mut self, host: &str, timeout_s: f64) -> Result<(), NetErr> {
        if !self.allowed.contains(&host) { return Err(NetErr(format!("refusing host {}", host))); }
        let fresh = self.conns.get(host).map_or(false, |c| c.last.elapsed().as_secs_f64() < self.idle_s);
        if !fresh { let c = self.open(host, Instant::now() + Duration::from_secs_f64(timeout_s))?; self.conns.insert(host.to_string(), c); }
        Ok(())
    }
}

/// In-process scripted transport for parity tests: returns queued responses per (method, path prefix) in order and
/// records every request. Err entries simulate network failures (timeouts).
#[derive(Default)]
pub struct Scripted {
    pub script: Vec<(String, String, Result<Resp, NetErr>)>,
    pub log: Vec<(String, String, Option<String>, Vec<(String, String)>)>,
}
impl Transport for Scripted {
    fn call(&mut self, method: &str, host: &str, path_q: &str, headers: &[(String, String)], body: Option<&[u8]>, _t: f64) -> Result<Resp, NetErr> {
        self.log.push((method.to_string(), format!("{}{}", host, path_q), body.map(|b| String::from_utf8_lossy(b).to_string()), headers.to_vec()));
        let path = path_q.split('?').next().unwrap_or(path_q);
        if let Some(i) = self.script.iter().position(|(m, p, _)| m == method && (path == p || (p.ends_with('*') && path.starts_with(&p[..p.len() - 1])))) {
            return self.script.remove(i).2;
        }
        Ok(Resp::new(599, serde_json::json!({"_raw": format!("no scripted response for {} {}", method, path)})))
    }
}
