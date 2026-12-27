//! pmr-order-info: READ-ONLY. GET /v1/order/{id} on Polymarket US for each id given (4 reads/s). Prints the order
//! objects (no keys, no headers). usage: pmr-order-info --config <live config.json> --pm ID [ID ...]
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
    let ids: Vec<String> = a.iter().skip_while(|x| *x != "--pm").skip(1).filter(|x| !x.starts_with("--")).cloned().collect();
    let raw: Value = match std::fs::read_to_string(&cfg).ok().and_then(|t| serde_json::from_str(&t).ok()) { Some(v) => v, None => { println!("READ ERROR: config"); std::process::exit(4) } };
    let ps = match (rd(&raw["pm_us"], "key_id_path"), rd(&raw["pm_us"], "secret_key_path")) { (Ok(k), Ok(s)) => match Signer::pm_from_b64(&k, &s) { Ok(x) => x, Err(e) => { println!("READ ERROR: signer {}", e); std::process::exit(4) } }, _ => { println!("READ ERROR: key files"); std::process::exit(4) } };
    let host = pm_rust::live::pm::API_HOST;
    let mut ph = KeepAlive::new(vec![host], "pmr-order-info/1.0", 30.0);
    for id in ids {
        let path = format!("/v1/order/{}", id);
        match ph.call("GET", host, &path, &ps.header_pairs(now_ms(), "GET", &path), None, 15.0) {
            Ok(r) => { let mut o = r.body.get("order").cloned().unwrap_or(r.body.clone()); if let Some(m) = o.as_object_mut() { m.remove("marketMetadata"); } let s = o.to_string(); println!("PM {} HTTP {} {}", id, r.status, &s[..s.len().min(1600)]); }
            Err(e) => println!("PM {} ERROR {}", id, e.0),
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}
