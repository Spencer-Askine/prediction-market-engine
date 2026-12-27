//! Order request bytes. Bodies match the Python clients field for field:
//!  Kalshi  POST /trade-api/v2/portfolio/events/orders (V2 single book: price = YES price; buy NO p -> ask 1-p)
//!  PM US   POST /v1/orders (IOC hedges/exits; v1 body). Fill-or-kill on PM US is disabled: refused before any bytes.
//! Everything except the timestamp + signature header lines is pre-built per market (OrderTemplate), so the send path
//! only formats numbers, signs, and writes one buffer to an already-open keep-alive TLS connection.
use crate::risk::{Act, RiskErr, TifK};
use crate::sign::Signer;

pub const KALSHI_HOST: &str = "api.elections.kalshi.com";
pub const KALSHI_ALT_HOST: &str = "external-api.kalshi.com";
pub const KALSHI_ORDER_PATH: &str = "/trade-api/v2/portfolio/events/orders";
pub const PM_HOST: &str = "api.polymarket.us";
pub const PM_ORDER_PATH: &str = "/v1/orders";
pub const PM_V2_ORDER_PATH: &str = "/v2/orders";
pub const PM_CANCEL_ALL_PATH: &str = "/v1/orders/open/cancel";
pub const FORBIDDEN_HOSTS: [&str; 2] = ["clob.polymarket.com", "polymarket.com"];

pub fn check_host(host: &str) -> Result<(), String> {
    let ok = [KALSHI_HOST, KALSHI_ALT_HOST, PM_HOST, "gateway.polymarket.us"];
    if FORBIDDEN_HOSTS.iter().any(|f| host == *f) || !ok.contains(&host) { return Err(format!("refusing host {} (only the Kalshi Trade API and api.polymarket.us)", host)); }
    Ok(())
}

/// to_v2: (side, YES price) for buy/sell YES/NO
pub fn kalshi_v2(yes: bool, price: f64, act: Act) -> (&'static str, f64) {
    let bid = yes == (act == Act::Buy);
    (if bid { "bid" } else { "ask" }, crate::pyfmt::round(if yes { price } else { 1.0 - price }, 4))
}

fn tif_k(t: TifK) -> &'static str { match t { TifK::Fok => "fill_or_kill", TifK::Ioc => "immediate_or_cancel", TifK::Gtc => "good_till_canceled" } }

/// kalshi_live.build_body, same key order as the Python dict (json.dumps default separators).
pub fn kalshi_body(out: &mut Vec<u8>, ticker: &str, yes: bool, price: f64, qty: f64, tif: TifK, act: Act, cid: &str, reduce_only: bool, subaccount: Option<i64>) {
    use std::io::Write;
    let (side, px) = kalshi_v2(yes, price, act);
    let _ = write!(out, "{{\"ticker\": \"{}\", \"client_order_id\": \"{}\", \"side\": \"{}\", \"count\": \"{}.00\", \"price\": \"{:.4}\", \"time_in_force\": \"{}\", \"self_trade_prevention_type\": \"taker_at_cross\", \"cancel_order_on_pause\": true",
        ticker, cid, side, qty as i64, px, tif_k(tif));
    if reduce_only { out.extend_from_slice(b", \"reduce_only\": true"); }
    if let Some(s) = subaccount { let _ = write!(out, ", \"subaccount\": {}", s); }
    out.push(b'}');
}

pub fn pm_intent(act: Act, yes: bool) -> &'static str {
    match (act, yes) { (Act::Buy, true) => "ORDER_INTENT_BUY_LONG", (Act::Sell, true) => "ORDER_INTENT_SELL_LONG", (Act::Buy, false) => "ORDER_INTENT_BUY_SHORT", (Act::Sell, false) => "ORDER_INTENT_SELL_SHORT" }
}

/// pm_client.build_body (v1). quantity: int when whole, else float (as Python json.dumps).
pub fn pm_body(out: &mut Vec<u8>, slug: &str, yes: bool, yes_px: f64, qty: f64, tif: TifK, act: Act, max_block_s: u32) -> Result<(), RiskErr> {
    use std::io::Write;
    let tif_e = match tif { TifK::Ioc => "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL", TifK::Fok => return Err(RiskErr::FokDisabled), TifK::Gtc => return Err(RiskErr::Value("GTC never sent".into())) };
    let q = if qty.fract() == 0.0 { format!("{}", qty as i64) } else { crate::pyfmt::pystr(qty) };
    let _ = write!(out, "{{\"marketSlug\": \"{}\", \"type\": \"ORDER_TYPE_LIMIT\", \"price\": {{\"value\": \"{:.4}\", \"currency\": \"USD\"}}, \"quantity\": {}, \"tif\": \"{}\", \"intent\": \"{}\", \"manualOrderIndicator\": \"MANUAL_ORDER_INDICATOR_AUTOMATIC\", \"synchronousExecution\": true, \"maxBlockTime\": \"{}\"}}",
        slug, yes_px, q, tif_e, pm_intent(act, yes), max_block_s);
    Ok(())
}

/// Polymarket US POST /v2/orders passive post_only limit order (Phase 2B maker leg).
/// side: BID buys YES, ASK sells YES (= buys NO). price is always the YES book price in USD.
pub fn pm_v2_post_only_body(
    out: &mut Vec<u8>,
    slug: &str,
    pm_yes: bool,
    pm_yes_px: f64,
    qty: f64,
    expiration_time_ms: Option<i64>,
) -> Result<(), RiskErr> {
    use std::io::Write;
    if slug.is_empty() || !slug.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.') {
        return Err(RiskErr::Value("invalid marketSlug".into()));
    }
    if !(0.01..=0.99).contains(&pm_yes_px) || !pm_yes_px.is_finite() {
        return Err(RiskErr::Value(format!("pm_yes_px out of range: {}", pm_yes_px)));
    }
    if !qty.is_finite() || qty < 1.0 {
        return Err(RiskErr::Value(format!("maker qty must be >= 1: {}", qty)));
    }
    let side = if pm_yes { "BID" } else { "ASK" };
    let q = if qty.fract() == 0.0 { format!("{}", qty as i64) } else { crate::pyfmt::pystr(qty) };
    let px_s = format!("{:.2}", pm_yes_px);
    if let Some(exp_ms) = expiration_time_ms {
        let _ = write!(
            out,
            "{{\"marketSlug\": \"{}\", \"side\": \"{}\", \"price\": {{\"value\": \"{}\", \"currency\": \"USD\"}}, \"quantity\": \"{}\", \"time_in_force\": \"TIME_IN_FORCE_GOOD_TILL_DATE\", \"post_only\": true, \"expiration_time_ms\": \"{}\"}}",
            slug, side, px_s, q, exp_ms
        );
    } else {
        let _ = write!(
            out,
            "{{\"marketSlug\": \"{}\", \"side\": \"{}\", \"price\": {{\"value\": \"{}\", \"currency\": \"USD\"}}, \"quantity\": \"{}\", \"time_in_force\": \"TIME_IN_FORCE_GOOD_TILL_CANCEL\", \"post_only\": true}}",
            slug, side, px_s, q
        );
    }
    Ok(())
}

/// Pre-built HTTP/1.1 request head for one venue (host + path + static headers). Keep-alive connection reuse.
pub struct OrderTemplate { pub head: Vec<u8>, pub path: &'static str, pub host: &'static str }
impl OrderTemplate {
    pub fn new(host: &'static str, path: &'static str) -> OrderTemplate {
        check_host(host).expect("allowed host");
        let mut head = Vec::with_capacity(256);
        head.extend_from_slice(format!("POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nConnection: keep-alive\r\nUser-Agent: pm-rust/0.1\r\n", path, host).as_bytes());
        OrderTemplate { head, path, host }
    }
    /// Full request bytes: head + auth headers (ts, signature) + Content-Length + body.
    pub fn request(&self, out: &mut Vec<u8>, signer: &Signer, ts_ms: u64, body: &[u8]) {
        out.clear();
        out.extend_from_slice(&self.head);
        signer.write_headers(out, ts_ms, "POST", self.path);
        out.extend_from_slice(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes());
        out.extend_from_slice(body);
    }
}

impl OrderTemplate {
    pub fn request_presigned(&self, out: &mut Vec<u8>, signer: &Signer, ts_ms: u64, sig: &str, body: &[u8]) {
        out.clear();
        out.extend_from_slice(&self.head);
        signer.write_headers_presigned(out, ts_ms, sig);
        out.extend_from_slice(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes());
        out.extend_from_slice(body);
    }
}

pub fn new_cid(prefix: &str) -> String { use rand::Rng; let n: u128 = rand::thread_rng().gen(); format!("{}{:024x}", prefix, n & ((1u128 << 96) - 1)) }

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn kalshi_body_shape() {
        let mut b = vec![];
        kalshi_body(&mut b, "KXBTCD-26DEC1417-T100000", false, 0.37, 2.0, TifK::Fok, Act::Buy, "pmpk-abc", false, None);
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["side"], "ask"); // buy NO 0.37 -> ask YES 0.63
        assert_eq!(v["price"], "0.6300");
        assert_eq!(v["count"], "2.00");
        assert_eq!(v["time_in_force"], "fill_or_kill");
        assert_eq!(v["self_trade_prevention_type"], "taker_at_cross");
        assert!(v.get("reduce_only").is_none());
        let mut b = vec![];
        kalshi_body(&mut b, "T", true, 0.55, 1.0, TifK::Ioc, Act::Sell, "c", true, None);
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["side"], "ask"); assert_eq!(v["price"], "0.5500"); assert_eq!(v["reduce_only"], true);
    }
    #[test]
    fn pm_body_and_fok_refused() {
        let mut b = vec![];
        pm_body(&mut b, "btc-above-100000", false, 0.62, 3.0, TifK::Ioc, Act::Buy, 2).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["intent"], "ORDER_INTENT_BUY_SHORT");
        assert_eq!(v["quantity"], 3);
        assert_eq!(v["price"]["value"], "0.6200");
        assert_eq!(v["tif"], "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL");
        let mut b2 = vec![];
        assert_eq!(pm_body(&mut b2, "s", true, 0.5, 1.0, TifK::Fok, Act::Buy, 2), Err(RiskErr::FokDisabled));
        assert!(b2.is_empty());
        let mut b3 = vec![]; pm_body(&mut b3, "s", true, 0.5, 0.1, TifK::Ioc, Act::Sell, 2).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&b3).unwrap(); assert_eq!(v["quantity"], 0.1);
    }
    #[test]
    fn hosts() {
        assert!(check_host("clob.polymarket.com").is_err());
        assert!(check_host("api.polymarket.us").is_ok());
        assert!(check_host("evil.example").is_err());
    }
    #[test]
    fn cid_unique() { let a = new_cid("pmpk-"); assert_eq!(a.len(), 5 + 24); assert_ne!(a, new_cid("pmpk-")); }
    #[test]
    fn pm_v2_post_only_shape() {
        let mut b = vec![];
        pm_v2_post_only_body(&mut b, "btc-above-100k", true, 0.45, 4.0, Some(1798761600000)).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["marketSlug"], "btc-above-100k");
        assert_eq!(v["side"], "BID");
        assert_eq!(v["price"]["value"], "0.45");
        assert_eq!(v["price"]["currency"], "USD");
        assert_eq!(v["quantity"], "4");
        assert_eq!(v["time_in_force"], "TIME_IN_FORCE_GOOD_TILL_DATE");
        assert_eq!(v["post_only"], true);
        assert_eq!(v["expiration_time_ms"], "1798761600000");

        let mut b2 = vec![];
        pm_v2_post_only_body(&mut b2, "btc-above-100k", false, 0.55, 2.0, None).unwrap();
        let v2: serde_json::Value = serde_json::from_slice(&b2).unwrap();
        assert_eq!(v2["side"], "ASK");
        assert_eq!(v2["price"]["value"], "0.55");
        assert_eq!(v2["time_in_force"], "TIME_IN_FORCE_GOOD_TILL_CANCEL");
        assert!(v2.get("expiration_time_ms").is_none());

        let mut bad = vec![];
        assert!(pm_v2_post_only_body(&mut bad, "s", true, 0.0, 1.0, None).is_err());
        assert!(pm_v2_post_only_body(&mut bad, "s", true, 0.5, 0.5, None).is_err());
    }
}
