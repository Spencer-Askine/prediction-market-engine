//! Off-loop HTTP workers for Phase 2B Maker-Taker REST calls:
//! 1. `pm-maker-post`: POST /v2/orders (post_only: true), enforcing the hard 1/s entry rate limit,
//!    dropping stale queued posts (>1500ms old), and parsing HTTP 200 `executions[]` +
//!    `POST_ONLY_WOULD_CROSS` 400 errors.
//! 2. `pm-maker-cancel`: dedicated thread + keep-alive TLS connection for POST /v1/order/{id}/cancel
//!    and POST /v1/orders/open/cancel so urgent cancels NEVER wait behind a 5-second POST /v2/orders!
use super::http::{KeepAlive, Transport};
use super::pm::API_HOST;
use crate::feeds::{parse_pm_v2_executions, PmOrderEvt};
use crate::orders::{pm_v2_post_only_body, PM_CANCEL_ALL_PATH, PM_V2_ORDER_PATH};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Drop queued POSTs older than this before sending so a 1/s gap or 5s POST never submits stale prices.
pub const MAX_QUEUED_POST_AGE_MS: u64 = 1500;

#[derive(Clone, Debug)]
pub enum MakerPostCmd {
    Post {
        slug: String,
        pm_yes: bool,
        pm_yes_px: f64,
        qty: f64,
        expiration_time_ms: i64,
        idem_key: String,
        enqueued_at: Instant,
        ticket: u64,
        /// Journal to fsync on this thread before the wire POST (write-ahead stays durable-before-send).
        journal_sync: Option<std::path::PathBuf>,
    },
}

#[derive(Clone, Debug)]
pub enum MakerCancelCmd {
    Cancel {
        order_id: String,
        slug: String,
        reason: &'static str,
    },
    CancelAll {
        reason: &'static str,
    },
    /// GET /v1/order/{id}: authoritative state for a cancel frame that omitted cumQuantity.
    Verify {
        order_id: String,
    },
}

#[derive(Clone, Debug)]
pub enum MakerResp {
    PostAck {
        idem_key: String,
        order_id: Option<String>,
        accepted: bool,
        definite_reject: bool,
        post_only_rejected: bool,
        stale_dropped: bool,
        pending: bool,
        executions: Vec<PmOrderEvt>,
        err: Option<String>,
    },
    CancelAck {
        order_id: String,
        ok: bool,
        err: Option<String>,
    },
    CancelAllAck {
        reason: &'static str,
        ok: bool,
        err: Option<String>,
    },
    /// The pre-send journal fsync failed; the POST was NOT sent.
    JournalFault {
        idem_key: String,
        err: String,
    },
    VerifyAck {
        order_id: String,
        result: Result<PmOrderEvt, String>,
    },
}

/// Parse a GET /v1/order/{id} reply into an order event (missing totals stay NaN, i.e. inconclusive).
pub fn parse_verify_reply(status: u16, body: &serde_json::Value) -> Result<PmOrderEvt, String> {
    if status != 200 {
        return Err(format!("HTTP {}", status));
    }
    let ord = body.get("order").ok_or_else(|| "reply has no order".to_string())?;
    crate::feeds::parse_pm_order_obj(ord, None, false).ok_or_else(|| "order has no id".to_string())
}

// Even epochs admit work. Pausing and resuming both invalidate old permits.
pub fn pause_posts(epoch: &AtomicU64, paused: bool) {
    let mut current = epoch.load(Ordering::Acquire);
    while (current & 1 != 0) != paused {
        match epoch.compare_exchange_weak(current, current.wrapping_add(1), Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(actual) => current = actual,
        }
    }
}

fn valid_permit(epoch: &AtomicU64, ticket: u64) -> bool {
    ticket & 1 == 0 && epoch.load(Ordering::Acquire) == ticket
}

pub struct MakerWorkers {
    pub post_tx: Sender<MakerPostCmd>,
    pub cancel_tx: Sender<MakerCancelCmd>,
    pub rx: Receiver<MakerResp>,
    /// Set to true on pause, circuit breaker, halt, or shutdown so queued POSTs abort before touching the wire.
    pub abort: Arc<AtomicU64>,
}

fn is_post_only_would_cross(body: &serde_json::Value) -> bool {
    if let Some(details) = body.get("details").and_then(|x| x.as_array()) {
        for d in details {
            if d.get("reason").and_then(|x| x.as_str()) == Some("POST_ONLY_WOULD_CROSS") {
                return true;
            }
        }
    }
    body.to_string().contains("POST_ONLY_WOULD_CROSS")
}

pub fn spawn(
    key_id: String,
    secret: String,
    timeout_s: f64,
    redirect: Option<std::net::SocketAddr>,
) -> MakerWorkers {
    let (post_tx, post_rx) = channel::<MakerPostCmd>();
    let (cancel_tx, cancel_rx) = channel::<MakerCancelCmd>();
    let (tx_r, rx_r) = channel::<MakerResp>();
    let abort = Arc::new(AtomicU64::new(0));

    // Thread 1: POST /v2/orders worker (1/s hard entry spacing; may block up to 5s on PM US).
    let tx_post_r = tx_r.clone();
    let abort_post = Arc::clone(&abort);
    let (kid1, sec1) = (key_id.clone(), secret.clone());
    std::thread::Builder::new()
        .name("pm-maker-post".into())
        .spawn(move || {
            let signer = match crate::sign::Signer::pm_from_b64(&kid1, &sec1) {
                Ok(s) => s,
                Err(_) => return,
            };
            drop((kid1, sec1));
            let mut http = KeepAlive::new(vec![API_HOST], "pmr-pm-maker-post/1.0", 45.0);
            #[cfg(any(test, feature = "mock"))]
            if let Some(a) = redirect {
                http.redirect_plain(API_HOST, a);
            }
            #[cfg(not(any(test, feature = "mock")))]
            let _ = redirect;
            let mut last_post: Option<Instant> = None;
            // Enforce hard 1/s entry rate limit on maker posts.
            let post_gap = Duration::from_millis(1000);
            let max_q_age = Duration::from_millis(MAX_QUEUED_POST_AGE_MS);
            while let Ok(cmd) = post_rx.recv() {
                let MakerPostCmd::Post { slug, pm_yes, pm_yes_px, qty, expiration_time_ms, idem_key, enqueued_at, ticket, journal_sync } = cmd;
                if !valid_permit(&abort_post, ticket) {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: true,
                        pending: false,
                        executions: vec![],
                        err: Some("aborted_before_wire_post".into()),
                    });
                    continue;
                }
                if enqueued_at.elapsed() > max_q_age {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: true,
                        pending: false,
                        executions: vec![],
                        err: Some("stale_queued_post_dropped".into()),
                    });
                    continue;
                }
                if let Some(t) = last_post {
                    let e = t.elapsed();
                    if e < post_gap {
                        std::thread::sleep(post_gap - e);
                    }
                }
                // Re-check abort flag and age after sleeping for the 1/s rate-limit gap so we never send after halt/cancel.
                if !valid_permit(&abort_post, ticket) {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: true,
                        pending: false,
                        executions: vec![],
                        err: Some("aborted_before_wire_post_after_gap".into()),
                    });
                    continue;
                }
                if enqueued_at.elapsed() > max_q_age {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: true,
                        pending: false,
                        executions: vec![],
                        err: Some("stale_queued_post_dropped_after_gap".into()),
                    });
                    continue;
                }
                last_post = Some(Instant::now());
                let mut body = Vec::with_capacity(256);
                if let Err(e) = pm_v2_post_only_body(&mut body, &slug, pm_yes, pm_yes_px, qty, Some(expiration_time_ms)) {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: false,
                        pending: false,
                        executions: vec![],
                        err: Some(format!("{:?}", e)),
                    });
                    continue;
                }
                let ms = crate::tm::now_utc() as u64 / 1000;
                let mut hdrs = signer.header_pairs(ms, "POST", PM_V2_ORDER_PATH);
                hdrs.push(("Idempotency-Key".into(), idem_key.clone()));
                // Give generous headroom above PM US's 5s synchronous wait.
                // Admission point. After this check the journal treats the POST as in flight.
                if !valid_permit(&abort_post, ticket) || enqueued_at.elapsed() > max_q_age {
                    let _ = tx_post_r.send(MakerResp::PostAck {
                        idem_key, order_id: None, accepted: false, definite_reject: true,
                        post_only_rejected: false, stale_dropped: true, pending: false,
                        executions: vec![], err: Some("wire_permit_expired".into()),
                    });
                    continue;
                }
                // Durable write-ahead BEFORE the wire POST, done here so the fsync never blocks the event loop.
                if let Some(p) = journal_sync.as_deref() {
                    if let Err(err) = crate::live::pstate::sync_journal(p) {
                        let _ = tx_post_r.send(MakerResp::JournalFault { idem_key, err });
                        continue;
                    }
                }
                let resp = match http.call("POST", API_HOST, PM_V2_ORDER_PATH, &hdrs, Some(&body), timeout_s.max(8.0)) {
                    Ok(r) if r.status == 200 => {
                        let oid = r.body.get("id").and_then(|x| x.as_str()).map(String::from);
                        let pending = r.body.get("pending").and_then(|x| x.as_bool()).unwrap_or(false);
                        let executions = parse_pm_v2_executions(&r.body);
                        MakerResp::PostAck {
                            idem_key,
                            order_id: oid.clone(),
                            accepted: oid.is_some(),
                            definite_reject: false,
                            post_only_rejected: false,
                            stale_dropped: false,
                            pending,
                            executions,
                            err: if oid.is_none() { Some("missing id in 200 reply".into()) } else { None },
                        }
                    }
                    Ok(r) if r.status == 400 => {
                        let po = is_post_only_would_cross(&r.body);
                        MakerResp::PostAck {
                            idem_key,
                            order_id: None,
                            accepted: false,
                            definite_reject: true,
                            post_only_rejected: po,
                            stale_dropped: false,
                            pending: false,
                            executions: vec![],
                            err: Some(format!("HTTP 400 (post_only={}): {}", po, r.body)),
                        }
                    }
                    Ok(r) if matches!(r.status, 401 | 403 | 404 | 422 | 429) => MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: true,
                        post_only_rejected: false,
                        stale_dropped: false,
                        pending: false,
                        executions: vec![],
                        err: Some(format!("HTTP {}: {}", r.status, r.body)),
                    },
                    Ok(r) => MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: false,
                        post_only_rejected: false,
                        stale_dropped: false,
                        pending: false,
                        executions: vec![],
                        err: Some(format!("HTTP {} (ambiguous)", r.status)),
                    },
                    Err(e) => MakerResp::PostAck {
                        idem_key,
                        order_id: None,
                        accepted: false,
                        definite_reject: false,
                        post_only_rejected: false,
                        stale_dropped: false,
                        pending: false,
                        executions: vec![],
                        err: Some(format!("{} (ambiguous)", e.0)),
                    },
                };
                if tx_post_r.send(resp).is_err() {
                    return;
                }
            }
        })
        .expect("spawn pm-maker-post");

    // Thread 2: Dedicated low-latency cancel worker (never blocked by 5s POST /v2/orders).
    std::thread::Builder::new()
        .name("pm-maker-cancel".into())
        .spawn(move || {
            let signer = match crate::sign::Signer::pm_from_b64(&key_id, &secret) {
                Ok(s) => s,
                Err(_) => return,
            };
            drop((key_id, secret));
            let mut http = KeepAlive::new(vec![API_HOST], "pmr-pm-maker-cancel/1.0", 45.0);
            #[cfg(any(test, feature = "mock"))]
            if let Some(a) = redirect {
                http.redirect_plain(API_HOST, a);
            }
            #[cfg(not(any(test, feature = "mock")))]
            let _ = redirect;
            while let Ok(cmd) = cancel_rx.recv() {
                let resp = match cmd {
                    MakerCancelCmd::Cancel { order_id, slug, reason: _ } => {
                        let path = format!("/v1/order/{}/cancel", super::common::quote(&order_id));
                        let body = serde_json::json!({"marketSlug": slug}).to_string();
                        let ms = crate::tm::now_utc() as u64 / 1000;
                        let hdrs = signer.header_pairs(ms, "POST", &path);
                        match http.call("POST", API_HOST, &path, &hdrs, Some(body.as_bytes()), timeout_s) {
                            Ok(r) if r.status == 200 => MakerResp::CancelAck { order_id, ok: true, err: None },
                            Ok(r) => MakerResp::CancelAck { order_id, ok: false, err: Some(format!("HTTP {}", r.status)) },
                            Err(e) => MakerResp::CancelAck { order_id, ok: false, err: Some(e.0) },
                        }
                    }
                    MakerCancelCmd::Verify { order_id } => {
                        let path = format!("/v1/order/{}", super::common::quote(&order_id));
                        let ms = crate::tm::now_utc() as u64 / 1000;
                        let hdrs = signer.header_pairs(ms, "GET", &path);
                        let result = match http.call("GET", API_HOST, &path, &hdrs, None, timeout_s) {
                            Ok(r) => {
                                crate::wire_capture::pm_get_order(r.status, &r.body);
                                parse_verify_reply(r.status, &r.body)
                            }
                            Err(e) => Err(e.0),
                        };
                        MakerResp::VerifyAck { order_id, result }
                    }
                    MakerCancelCmd::CancelAll { reason } => {
                        let body = b"{}";
                        let ms = crate::tm::now_utc() as u64 / 1000;
                        let hdrs = signer.header_pairs(ms, "POST", PM_CANCEL_ALL_PATH);
                        match http.call("POST", API_HOST, PM_CANCEL_ALL_PATH, &hdrs, Some(body), timeout_s) {
                            Ok(r) if r.status == 200 => MakerResp::CancelAllAck { reason, ok: true, err: None },
                            Ok(r) => MakerResp::CancelAllAck { reason, ok: false, err: Some(format!("HTTP {}", r.status)) },
                            Err(e) => MakerResp::CancelAllAck { reason, ok: false, err: Some(e.0) },
                        }
                    }
                };
                if tx_r.send(resp).is_err() {
                    return;
                }
            }
        })
        .expect("spawn pm-maker-cancel");

    MakerWorkers { post_tx, cancel_tx, rx: rx_r, abort }
}

#[cfg(test)]
#[test]
fn r8_resume_cannot_revive_a_sleeping_post() {
    let gate = AtomicU64::new(0);
    assert!(valid_permit(&gate, 0));
    pause_posts(&gate, true);
    assert!(!valid_permit(&gate, 1));
    pause_posts(&gate, false);
    assert!(!valid_permit(&gate, 0));
    assert!(valid_permit(&gate, 2));
}
