//! pm_prewarm worker (live only): reads PM US market metadata (GET /v1/market/slug/{slug}, public) for slugs as they
//! are subscribed or swapped in, and the buying power (GET /v1/account/balances) at most once per balance_cache_s, on
//! its own keep-alive connection and thread, so the first order on a new slug has nothing to fetch on the hot path.
//! Event-driven only: it reads when the main loop hands it new slugs and never polls on its own. 4 reads/s.
use super::http::{KeepAlive, Transport};
use super::pm::{bp_from_body, meta_from_body, meta_is_open, API_HOST, GATEWAY_HOST};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::{Duration, Instant};

/// What one batch produced (main loop: LiveExec::pm_cache_put).
pub struct Warm { pub metas: Vec<(String, Value)>, pub bal: Option<f64>, pub errors: Vec<String>, pub completed: Option<(usize, u64)> }

/// What one Kalshi prewarm batch produced (main loop: LiveExec::k_cache_put).
pub struct KWarm { pub metas: Vec<(String, Value)>, pub bals: Vec<(i64, f64)>, pub exch: Option<Value>, pub errors: Vec<String>, pub completed: Option<(usize, u64)> }

const READ_GAP: Duration = Duration::from_millis(250);
const FLUSH_EVERY: usize = 16;
const PENDING_CLOSED_TTL: Duration = Duration::from_secs(180);
const PENDING_CLOSED_POLL: Duration = Duration::from_secs(3);

pub fn spawn(key_id: String, secret: String, timeout_s: f64, bal_cache_s: f64, redirect: Option<std::net::SocketAddr>) -> (Sender<Vec<String>>, Receiver<Warm>) {
    let (tx_s, rx_s) = channel::<Vec<String>>();
    let (tx_w, rx_w) = channel::<Warm>();
    std::thread::Builder::new().name("pm-prewarm".into()).spawn(move || {
        let signer = match crate::sign::Signer::pm_from_b64(&key_id, &secret) { Ok(s) => s, Err(e) => { let _ = tx_w.send(Warm { metas: vec![], bal: None, errors: vec![format!("signer: {}", e)], completed: None }); return; } };
        drop((key_id, secret));
        let mut http = KeepAlive::new(vec![API_HOST, GATEWAY_HOST], "pmr-pm-prewarm/1.0", 55.0);
        #[cfg(any(test, feature = "mock"))]
        if let Some(a) = redirect { http.redirect_plain(API_HOST, a); http.redirect_plain(GATEWAY_HOST, a); }
        #[cfg(not(any(test, feature = "mock")))]
        let _ = redirect;
        let mut done: HashSet<String> = HashSet::new();
        let mut pending_closed: Vec<(String, Instant)> = Vec::new();
        let mut last_bal: Option<Instant> = None;
        let mut last_read: Option<Instant> = None;
        let gap = |last: &mut Option<Instant>| { if let Some(t) = *last { let e = t.elapsed(); if e < READ_GAP { std::thread::sleep(READ_GAP - e); } } *last = Some(Instant::now()); };
        loop {
            let mut batch: Vec<String> = Vec::new();
            let recv_res = if pending_closed.is_empty() {
                match rx_s.recv() {
                    Ok(b) => Ok(b),
                    Err(_) => break,
                }
            } else {
                match rx_s.recv_timeout(PENDING_CLOSED_POLL) {
                    Ok(b) => Ok(b),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(false),
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(true),
                }
            };
            match recv_res {
                Ok(b) => batch.extend(b),
                Err(true) => break,
                Err(false) => {}
            }
            while let Ok(more) = rx_s.try_recv() { batch.extend(more); }
            batch.sort_by_key(|s| !s.contains("-updown-15m-"));
            let had_batch = !batch.is_empty();
            let t0 = Instant::now();
            let mut w = Warm { metas: vec![], bal: None, errors: vec![], completed: None };
            // Fetch buying power FIRST so orders never wait 90+ seconds for the balance cache.
            if had_batch && last_bal.map_or(true, |t| t.elapsed().as_secs_f64() >= bal_cache_s) {
                gap(&mut last_read);
                let path = "/v1/account/balances";
                let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
                match http.call("GET", API_HOST, path, &signer.header_pairs(ms, "GET", path), None, timeout_s) {
                    Ok(r) if r.status == 200 => { w.bal = Some(bp_from_body(&r.body)); last_bal = Some(Instant::now()); }
                    Ok(r) => w.errors.push(format!("balance HTTP {}", r.status)),
                    Err(e) => w.errors.push(format!("balance: {}", e.0)),
                }
                if (w.bal.is_some() || !w.errors.is_empty()) && tx_w.send(std::mem::replace(&mut w, Warm { metas: vec![], bal: None, errors: vec![], completed: None })).is_err() { return; }
            }
            let mut newly_closed: Vec<(String, Instant)> = Vec::new();
            for slug in batch {
                if done.contains(&slug) { continue; }
                if pending_closed.iter().any(|(s, _)| s == &slug) || newly_closed.iter().any(|(s, _)| s == &slug) { continue; }
                gap(&mut last_read);
                match http.call("GET", GATEWAY_HOST, &format!("/v1/market/slug/{}", slug), &[], None, timeout_s) {
                    Ok(r) if r.status == 200 => {
                        let meta = meta_from_body(&slug, &r.body);
                        if meta_is_open(&meta) {
                            done.insert(slug.clone());
                            w.metas.push((slug, meta));
                        } else {
                            newly_closed.push((slug, Instant::now()));
                        }
                    }
                    Ok(r) => { w.errors.push(format!("market {} HTTP {}", slug, r.status)); }
                    Err(e) => { w.errors.push(format!("market {}: {}", slug, e.0)); }
                }
                if w.metas.len() >= FLUSH_EVERY { if tx_w.send(std::mem::replace(&mut w, Warm { metas: vec![], bal: None, errors: vec![], completed: None })).is_err() { return; } }
            }
            if !pending_closed.is_empty() {
                let now = Instant::now();
                let mut next_pending: Vec<(String, Instant)> = Vec::new();
                for (slug, enqueued_at) in pending_closed.drain(..) {
                    if done.contains(&slug) { continue; }
                    if now.saturating_duration_since(enqueued_at) >= PENDING_CLOSED_TTL {
                        w.errors.push(format!("market {} closed TTL expired after {}s", slug, PENDING_CLOSED_TTL.as_secs()));
                        continue;
                    }
                    gap(&mut last_read);
                    match http.call("GET", GATEWAY_HOST, &format!("/v1/market/slug/{}", slug), &[], None, timeout_s) {
                        Ok(r) if r.status == 200 => {
                            let meta = meta_from_body(&slug, &r.body);
                            if meta_is_open(&meta) {
                                done.insert(slug.clone());
                                w.metas.push((slug, meta));
                            } else {
                                next_pending.push((slug, enqueued_at));
                            }
                        }
                        Ok(r) => { w.errors.push(format!("market {} HTTP {}", slug, r.status)); next_pending.push((slug, enqueued_at)); }
                        Err(e) => { w.errors.push(format!("market {}: {}", slug, e.0)); next_pending.push((slug, enqueued_at)); }
                    }
                    if w.metas.len() >= FLUSH_EVERY { if tx_w.send(std::mem::replace(&mut w, Warm { metas: vec![], bal: None, errors: vec![], completed: None })).is_err() { return; } }
                }
                pending_closed = next_pending;
            }
            pending_closed.extend(newly_closed);
            if had_batch || !w.metas.is_empty() {
                w.completed = Some((done.len(), t0.elapsed().as_millis() as u64));
            }
            if w.completed.is_some() || !w.metas.is_empty() || w.bal.is_some() || !w.errors.is_empty() {
                if tx_w.send(w).is_err() { return; }
            }
        }
    }).expect("spawn pm-prewarm");
    (tx_s, rx_w)
}

/// Event-driven Kalshi prewarm worker: fetches exchange status, shard balance, and market metadata off the Tokio
/// event loop so newly seen tickers never block WebSocket reads. Paced by `reads_per_s`.
pub fn spawn_kalshi(host: &'static str, key_id: String, pem: String, timeout_s: f64, reads_per_s: f64, subaccount: Option<i64>, shard_hint: Option<i64>, redirect: Option<std::net::SocketAddr>) -> (Sender<Vec<String>>, Receiver<KWarm>) {
    let (tx_s, rx_s) = channel::<Vec<String>>();
    let (tx_w, rx_w) = channel::<KWarm>();
    std::thread::Builder::new().name("k-prewarm".into()).spawn(move || {
        let signer = match crate::sign::Signer::kalshi_from_pem(&key_id, &pem) {
            Ok(s) => s,
            Err(e) => { let _ = tx_w.send(KWarm { metas: vec![], bals: vec![], exch: None, errors: vec![format!("signer: {}", e)], completed: None }); return; }
        };
        drop((key_id, pem));
        let mut http = KeepAlive::new(vec![host], "pmr-k-prewarm/1.0", 55.0);
        #[cfg(any(test, feature = "mock"))]
        if let Some(a) = redirect { http.redirect_plain(host, a); }
        #[cfg(not(any(test, feature = "mock")))]
        let _ = redirect;
        let read_gap = Duration::from_secs_f64((1.0 / reads_per_s.max(1.0)).max(0.05));
        let mut done: HashSet<String> = HashSet::new();
        let mut pending_closed: Vec<(String, Instant)> = Vec::new();
        let mut warmed_shards: HashSet<i64> = HashSet::new();
        let mut exch_done = false;
        let mut last_read: Option<Instant> = None;
        let gap = |last: &mut Option<Instant>| { if let Some(t) = *last { let e = t.elapsed(); if e < read_gap { std::thread::sleep(read_gap - e); } } *last = Some(Instant::now()); };
        let empty = || KWarm { metas: vec![], bals: vec![], exch: None, errors: vec![], completed: None };
        let warm_shard = |s: i64, http: &mut KeepAlive, last_read: &mut Option<Instant>, warmed_shards: &mut HashSet<i64>, w: &mut KWarm| {
            if warmed_shards.contains(&s) { return; }
            gap(last_read);
            let bpath = format!("{}/portfolio/balance", super::kalshi::PATH_PREFIX);
            let mut q = vec![("exchange_index", s.to_string())];
            if let Some(sub) = subaccount { q.push(("subaccount", sub.to_string())); }
            let pq = format!("{}?{}", bpath, super::common::urlencode(&q));
            let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
            match http.call("GET", host, &pq, &signer.header_pairs(ms, "GET", &bpath), None, timeout_s) {
                Ok(br) if br.status == 200 => {
                    let usd = if br.body.get("balance_dollars").map_or(false, |x| !x.is_null()) { super::common::fv(br.body.get("balance_dollars"), 0.0) }
                              else if br.body.get("balance").map_or(false, |x| !x.is_null()) { super::common::fv(br.body.get("balance"), 0.0) / 100.0 }
                              else { 0.0 };
                    w.bals.push((s, usd));
                    warmed_shards.insert(s);
                }
                Ok(br) => w.errors.push(format!("balance shard {} HTTP {}", s, br.status)),
                Err(e) => w.errors.push(format!("balance shard {}: {}", s, e.0)),
            }
        };
        loop {
            let mut batch: Vec<String> = Vec::new();
            let recv_res = if pending_closed.is_empty() {
                match rx_s.recv() {
                    Ok(b) => Ok(b),
                    Err(_) => break,
                }
            } else {
                match rx_s.recv_timeout(PENDING_CLOSED_POLL) {
                    Ok(b) => Ok(b),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(false),
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(true),
                }
            };
            match recv_res {
                Ok(b) => batch.extend(b),
                Err(true) => break,
                Err(false) => {}
            }
            while let Ok(more) = rx_s.try_recv() { batch.extend(more); }
            batch.sort_by_key(|t| !t.contains("15M-"));
            let had_batch = !batch.is_empty();
            let t0 = Instant::now();
            let mut w = empty();
            if had_batch && !exch_done {
                gap(&mut last_read);
                let path = format!("{}/exchange/status", super::kalshi::PATH_PREFIX);
                match http.call("GET", host, &path, &[], None, timeout_s) {
                    Ok(r) if r.status == 200 => { w.exch = Some(r.body); exch_done = true; }
                    Ok(r) => w.errors.push(format!("exchange/status HTTP {}", r.status)),
                    Err(e) => w.errors.push(format!("exchange/status: {}", e.0)),
                }
            }
            if had_batch {
                let init_sh = shard_hint.unwrap_or(0);
                warm_shard(init_sh, &mut http, &mut last_read, &mut warmed_shards, &mut w);
            }
            if (!w.bals.is_empty() || w.exch.is_some() || !w.errors.is_empty()) && tx_w.send(std::mem::replace(&mut w, empty())).is_err() { return; }
            let mut newly_closed: Vec<(String, Instant)> = Vec::new();
            for tk in batch {
                if done.contains(&tk) { continue; }
                if pending_closed.iter().any(|(s, _)| s == &tk) || newly_closed.iter().any(|(s, _)| s == &tk) { continue; }
                gap(&mut last_read);
                let path = format!("{}/markets/{}", super::kalshi::PATH_PREFIX, super::common::quote(&tk));
                match http.call("GET", host, &path, &[], None, timeout_s) {
                    Ok(r) if r.status == 200 => {
                        let e = serde_json::json!({});
                        let m = r.body.get("market").filter(|m| m.is_object()).unwrap_or(&e);
                        let ranges = m.get("price_ranges").filter(|x| super::common::truthy(Some(x))).cloned().unwrap_or(serde_json::json!([]));
                        let sh = m.get("exchange_index").and_then(|x| x.as_i64());
                        let meta = serde_json::json!({"status": m.get("status").cloned().unwrap_or(Value::Null), "ranges": ranges,
                            "exchange_index": m.get("exchange_index").cloned().unwrap_or(Value::Null),
                            "ticker": if super::common::truthy(m.get("ticker")) { m["ticker"].clone() } else { Value::String(tk.clone()) }});
                        if let Some(s) = sh {
                            warm_shard(s, &mut http, &mut last_read, &mut warmed_shards, &mut w);
                        }
                        if meta.get("status").and_then(|s| s.as_str()) == Some("active") {
                            done.insert(tk.clone());
                            w.metas.push((tk, meta));
                        } else {
                            newly_closed.push((tk, Instant::now()));
                        }
                    }
                    Ok(r) => { w.errors.push(format!("market {} HTTP {}", tk, r.status)); }
                    Err(e) => { w.errors.push(format!("market {}: {}", tk, e.0)); }
                }
                if w.metas.len() >= FLUSH_EVERY { if tx_w.send(std::mem::replace(&mut w, empty())).is_err() { return; } }
            }
            if !pending_closed.is_empty() {
                let now = Instant::now();
                let mut next_pending: Vec<(String, Instant)> = Vec::new();
                for (tk, enqueued_at) in pending_closed.drain(..) {
                    if done.contains(&tk) { continue; }
                    if now.saturating_duration_since(enqueued_at) >= PENDING_CLOSED_TTL {
                        w.errors.push(format!("market {} non-active TTL expired after {}s", tk, PENDING_CLOSED_TTL.as_secs()));
                        continue;
                    }
                    gap(&mut last_read);
                    let path = format!("{}/markets/{}", super::kalshi::PATH_PREFIX, super::common::quote(&tk));
                    match http.call("GET", host, &path, &[], None, timeout_s) {
                        Ok(r) if r.status == 200 => {
                            let e = serde_json::json!({});
                            let m = r.body.get("market").filter(|m| m.is_object()).unwrap_or(&e);
                            let ranges = m.get("price_ranges").filter(|x| super::common::truthy(Some(x))).cloned().unwrap_or(serde_json::json!([]));
                            let sh = m.get("exchange_index").and_then(|x| x.as_i64());
                            let meta = serde_json::json!({"status": m.get("status").cloned().unwrap_or(Value::Null), "ranges": ranges,
                                "exchange_index": m.get("exchange_index").cloned().unwrap_or(Value::Null),
                                "ticker": if super::common::truthy(m.get("ticker")) { m["ticker"].clone() } else { Value::String(tk.clone()) }});
                            if let Some(s) = sh {
                                warm_shard(s, &mut http, &mut last_read, &mut warmed_shards, &mut w);
                            }
                            if meta.get("status").and_then(|s| s.as_str()) == Some("active") {
                                done.insert(tk.clone());
                                w.metas.push((tk, meta));
                            } else {
                                next_pending.push((tk, enqueued_at));
                            }
                        }
                        Ok(r) => { w.errors.push(format!("market {} HTTP {}", tk, r.status)); next_pending.push((tk, enqueued_at)); }
                        Err(e) => { w.errors.push(format!("market {}: {}", tk, e.0)); next_pending.push((tk, enqueued_at)); }
                    }
                    if w.metas.len() >= FLUSH_EVERY { if tx_w.send(std::mem::replace(&mut w, empty())).is_err() { return; } }
                }
                pending_closed = next_pending;
            }
            pending_closed.extend(newly_closed);
            if had_batch || !w.metas.is_empty() {
                w.completed = Some((done.len(), t0.elapsed().as_millis() as u64));
            }
            if w.completed.is_some() || !w.metas.is_empty() || !w.bals.is_empty() || w.exch.is_some() || !w.errors.is_empty() {
                if tx_w.send(w).is_err() { return; }
            }
        }
    }).expect("spawn k-prewarm");
    (tx_s, rx_w)
}
