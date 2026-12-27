//! pmr-sell-once: ONE-OFF manual close of a single Kalshi position (Operator approved Dec 15 2026 8:21 AM ET).
//! Reads the position and the book (read-only); without --execute it stops there. With --execute it sends exactly ONE
//! immediate-or-cancel reduce-only sell at the current best bid for the held side, then re-reads the position.
//! Never retries, never resends, prints no keys. Exit: 0 position now 0; 2 precondition failed (nothing sent);
//! 5 order result unclear / partial / position not 0 (check by hand).
//! usage: pmr-sell-once --config <live config.json> --ticker T --side no|yes --count N [--execute]
use pm_rust::live::http::{KeepAlive, Transport};
use pm_rust::sign::Signer;
use serde_json::Value;

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1)).cloned() }
fn rd(v: &Value, k: &str) -> Result<String, String> {
    let p = v.get(k).and_then(|x| x.as_str()).ok_or(format!("{} missing in config", k))?;
    std::fs::read_to_string(p).map(|s| s.trim().to_string()).map_err(|_| format!("cannot read the file at config {}", k))
}
fn num(v: Option<&Value>) -> Option<f64> { match v { Some(Value::String(s)) => s.parse().ok(), Some(x) => x.as_f64(), None => None } }
fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0) }

fn main() {
    let a: Vec<String> = std::env::args().collect();
    std::process::exit(match run(&a) { Ok(c) => c, Err(e) => { println!("STOP: {}", e); 2 } });
}

fn run(a: &[String]) -> Result<i32, String> {
    let raw: Value = serde_json::from_str(&std::fs::read_to_string(arg(a, "--config").ok_or("--config")?).map_err(|_| "cannot read --config")?).map_err(|e| format!("config: {}", e))?;
    let tk = arg(a, "--ticker").ok_or("--ticker")?;
    let side = arg(a, "--side").ok_or("--side")?; if side != "no" && side != "yes" { return Err("--side must be no or yes".into()); }
    let count: f64 = arg(a, "--count").and_then(|s| s.parse().ok()).ok_or("--count")?;
    let execute = a.iter().any(|x| x == "--execute");
    let base = raw["kalshi"].get("base_url").and_then(|x| x.as_str()).unwrap_or("https://external-api.kalshi.com/trade-api/v2").trim_end_matches('/').to_string();
    let host: &'static str = pm_rust::live::kalshi::HOSTS.iter().copied().find(|h| base == format!("https://{}{}", h, pm_rust::live::kalshi::PATH_PREFIX)).ok_or("Kalshi base_url is not a production Trade API base")?;
    let ks = Signer::kalshi_from_pem(&rd(&raw["kalshi"], "key_id_path")?, &rd(&raw["kalshi"], "private_key_path")?)?;
    let mut h = KeepAlive::new(vec![host], "pmr-sell-once/1.0", 30.0);
    let pre = pm_rust::live::kalshi::PATH_PREFIX;
    let mut get = |rel: &str, q: &str, auth: bool| -> Result<(u16, Value), String> {
        let path = format!("{}{}", pre, rel);
        let pq = if q.is_empty() { path.clone() } else { format!("{}?{}", path, q) };
        let hd = if auth { ks.header_pairs(now_ms(), "GET", &path) } else { vec![] };
        let r = h.call("GET", host, &pq, &hd, None, 15.0).map_err(|e| format!("GET {}: {}", rel, e.0))?;
        std::thread::sleep(std::time::Duration::from_millis(250));
        Ok((r.status, r.body))
    };
    let pos = |get: &mut dyn FnMut(&str, &str, bool) -> Result<(u16, Value), String>| -> Result<f64, String> {
        let (st, b) = get("/portfolio/positions", &format!("ticker={}&count_filter=position", tk), true)?;
        if st != 200 { return Err(format!("positions HTTP {}", st)); }
        Ok(b.get("market_positions").and_then(|x| x.as_array()).and_then(|v| v.iter().find(|m| m.get("ticker").and_then(|x| x.as_str()) == Some(tk.as_str())))
            .and_then(|m| num(m.get("position_fp").or(m.get("position")))).unwrap_or(0.0))
    };
    // 1) position must be exactly the expected count on the expected side (Kalshi: negative = No)
    let p0 = pos(&mut get)?;
    let want = if side == "no" { -count } else { count };
    println!("position {} = {} (expect {})", tk, p0, want);
    if (p0 - want).abs() > 1e-9 { return Err("position is not exactly as expected; nothing sent".into()); }
    let (st, m) = get(&format!("/markets/{}", tk), "", false)?;
    if st == 200 { let m = &m["market"]; println!("market: status={} floor_strike={} close={} | {}", m["status"], m["floor_strike"], m["close_time"], m["yes_sub_title"]); }
    // 2) best bid for the held side
    let (st, b) = get(&format!("/markets/{}/orderbook", tk), "depth=5", false)?;
    if st != 200 { return Err(format!("orderbook HTTP {}", st)); }
    let lv: Vec<(f64, f64)> = b.get("orderbook_fp").and_then(|o| o.get(if side == "no" { "no_dollars" } else { "yes_dollars" })).and_then(|x| x.as_array())
        .map(|a| a.iter().filter_map(|pq| Some((num(pq.get(0))?, num(pq.get(1))?))).collect()).unwrap_or_default();
    let best = lv.iter().cloned().fold(None, |acc: Option<(f64, f64)>, x| match acc { None => Some(x), Some(y) => Some(if x.0 > y.0 { x } else { y }) });
    let Some((bid, bq)) = best else { return Err(format!("no {} bid on the book; nothing sent", side)) };
    println!("best {} bid {:.4} x {}", side, bid, bq);
    if !execute { println!("dry: would send ONE IOC reduce-only sell of {} {} at {:.4}", count, side, bid); return Ok(2); }
    // 3) ONE order, never retried
    let cid = format!("pmrmanual{}", now_ms());
    let mut body = Vec::new();
    let sub = raw["kalshi"].get("subaccount").and_then(|x| x.as_i64());
    pm_rust::orders::kalshi_body(&mut body, &tk, side == "yes", bid, count, pm_rust::risk::TifK::Ioc, pm_rust::risk::Act::Sell, &cid, true, sub);
    println!("send: {}", String::from_utf8_lossy(&body));
    let path = format!("{}/portfolio/events/orders", pre);
    let mut h2 = KeepAlive::new(vec![host], "pmr-sell-once/1.0", 30.0);
    let r = h2.call("POST", host, &path, &ks.header_pairs(now_ms(), "POST", &path), Some(&body), 15.0);
    let mut code = 0;
    match r {
        Err(e) => { println!("UNCLEAR: network error on the order POST ({}); NOT retried", e.0); code = 5; }
        Ok(r) => {
            let b = &r.body;
            let o = b.get("order").unwrap_or(b);
            println!("reply HTTP {}: order_id={} status={} fill_count={} remaining_count={} average_fill_price={} fee={}", r.status, o["order_id"], o["status"], o["fill_count"].to_string() + &b["fill_count"].to_string(), o["remaining_count"].to_string() + &b["remaining_count"].to_string(), o["average_fill_price"].to_string() + &b["average_fill_price"].to_string(), b["average_fee_paid"]);
            if r.status != 200 && r.status != 201 { println!("raw: {}", b.to_string().chars().take(400).collect::<String>()); code = 5; }
        }
    }
    // 4) read back
    std::thread::sleep(std::time::Duration::from_millis(1200));
    let p1 = pos(&mut get)?;
    println!("position after: {} = {}", tk, p1);
    if p1 != 0.0 { code = 5; }
    println!("{}", if code == 0 { "CLOSED" } else { "CHECK BY HAND" });
    Ok(code)
}
