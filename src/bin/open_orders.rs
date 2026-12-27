//! pmr-open-orders: READ-ONLY. GET /v1/orders/open on Polymarket US (one request). Prints open orders' ids, slugs,
//! states and remaining size (no keys, no headers). usage: pmr-open-orders --config <live config.json>
use pm_rust::live::http::{KeepAlive, Transport};
use pm_rust::sign::Signer;
use serde_json::Value;

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1)).cloned() }
fn rd(v: &Value, k: &str) -> Result<String, String> {
    let p = v.get(k).and_then(|x| x.as_str()).ok_or(format!("{} missing in config", k))?;
    std::fs::read_to_string(p).map(|s| s.trim().to_string()).map_err(|_| format!("cannot read the file at config {}", k))
}
fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0) }

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let cfg = arg(&a, "--config").unwrap_or_default();
    let raw: Value = match std::fs::read_to_string(&cfg).ok().and_then(|t| serde_json::from_str(&t).ok()) { Some(v) => v, None => { println!("READ ERROR: config"); std::process::exit(4) } };
    let ps = match (rd(&raw["pm_us"], "key_id_path"), rd(&raw["pm_us"], "secret_key_path")) { (Ok(k), Ok(s)) => match Signer::pm_from_b64(&k, &s) { Ok(x) => x, Err(e) => { println!("READ ERROR: signer {}", e); std::process::exit(4) } }, _ => { println!("READ ERROR: key files"); std::process::exit(4) } };
    let host = pm_rust::live::pm::API_HOST;
    let mut ph = KeepAlive::new(vec![host], "pmr-open-orders/1.0", 30.0);
    let path = "/v1/orders/open";
    match ph.call("GET", host, path, &ps.header_pairs(now_ms(), "GET", path), None, 15.0) {
        Ok(r) => {
            println!("PM open orders HTTP {}", r.status);
            if r.status != 200 { let s = r.body.to_string(); println!("body: {}", &s[..s.len().min(300)]); std::process::exit(4); }
            let arr = r.body.get("orders").and_then(|x| x.as_array()).cloned()
                .or_else(|| r.body.as_array().cloned());
            match arr {
                Some(os) => {
                    println!("open orders: {}", os.len());
                    for o in &os {
                        let g = |k: &str| o.get(k).map(|v| v.as_str().map(String::from).unwrap_or_else(|| v.to_string())).unwrap_or_default();
                        println!("  {} {} {} leaves={} state={}", g("id"), g("marketSlug"), g("side"), g("leavesQuantity"), g("state"));
                    }
                    std::process::exit(if os.is_empty() { 0 } else { 3 });
                }
                None => { let s = r.body.to_string(); println!("unexpected shape: {}", &s[..s.len().min(400)]); std::process::exit(4); }
            }
        }
        Err(e) => { println!("PM open orders ERROR {}", e.0); std::process::exit(4); }
    }
}
