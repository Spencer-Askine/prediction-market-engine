//! pmr-flat-check: READ-ONLY pre-deploy check that the live account is flat on the venues Rust trades.
//! Kalshi: GET /portfolio/positions (count_filter=position) and GET /portfolio/orders?status=resting.
//! Polymarket US: GET /v1/portfolio/positions. Never places, amends or cancels anything (only GET requests exist here).
//! Prints tickers/slugs and contract counts only (never keys). Exit 0 = flat, 3 = not flat, 4 = could not read.
//! usage: pmr-flat-check --config <live config.json> [--all]   (default: crypto series only: KXBTCD/KXETHD/KXSOLD/KXXRPD, PM cpc*)
use pm_rust::live::http::{KeepAlive, Transport};
use pm_rust::sign::Signer;
use serde_json::Value;

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1)).cloned() }
fn rd(v: &Value, k: &str) -> Result<String, String> {
    let p = v.get(k).and_then(|x| x.as_str()).ok_or(format!("{} missing in config", k))?;
    std::fs::read_to_string(p).map(|s| s.trim().to_string()).map_err(|_| format!("cannot read the file at config {}", k))
}
fn num(v: Option<&Value>) -> f64 { match v { Some(Value::String(s)) => s.parse().unwrap_or(0.0), Some(x) => x.as_f64().unwrap_or(0.0), None => 0.0 } }
fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0) }
fn enc(s: &str) -> String { s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{:02X}", b) }).collect() }

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let all = a.iter().any(|x| x == "--all");
    let code = match run(&arg(&a, "--config").unwrap_or_default(), all) { Ok(true) => 0, Ok(false) => 3, Err(e) => { println!("READ ERROR: {}", e); 4 } };
    std::process::exit(code);
}

fn run(cfg_path: &str, all: bool) -> Result<bool, String> {
    let raw: Value = serde_json::from_str(&std::fs::read_to_string(cfg_path).map_err(|_| "cannot read --config".to_string())?).map_err(|e| format!("config json: {}", e))?;
    let crypto_k = |t: &str| all || ["KXBTCD", "KXETHD", "KXSOLD", "KXXRPD"].iter().any(|s| t.starts_with(s));
    let crypto_p = |s: &str| all || s.starts_with("cpc");
    let mut flat = true;
    // ---- Kalshi (same production host rule as pmr live)
    let base = raw["kalshi"].get("base_url").and_then(|x| x.as_str()).unwrap_or("https://external-api.kalshi.com/trade-api/v2").trim_end_matches('/').to_string();
    let khost: &'static str = pm_rust::live::kalshi::HOSTS.iter().copied().find(|h| base == format!("https://{}{}", h, pm_rust::live::kalshi::PATH_PREFIX)).ok_or("Kalshi base_url is not a production Trade API base")?;
    let ks = Signer::kalshi_from_pem(&rd(&raw["kalshi"], "key_id_path")?, &rd(&raw["kalshi"], "private_key_path")?)?;
    let mut kh = KeepAlive::new(vec![khost], "pmr-flat-check/1.0", 30.0);
    let mut kget = |rel: &str, q: &str| -> Result<Value, String> {
        let path = format!("{}{}", pm_rust::live::kalshi::PATH_PREFIX, rel);
        let pq = if q.is_empty() { path.clone() } else { format!("{}?{}", path, q) };
        let r = kh.call("GET", khost, &pq, &ks.header_pairs(now_ms(), "GET", &path), None, 15.0).map_err(|e| format!("Kalshi {}: {}", rel, e.0))?;
        if r.status != 200 { return Err(format!("Kalshi {} HTTP {}", rel, r.status)); }
        std::thread::sleep(std::time::Duration::from_millis(250)); // well under 10 reads/s
        Ok(r.body)
    };
    let (mut cursor, mut kpos, mut pages) = (String::new(), 0usize, 0);
    loop {
        let q = format!("count_filter=position&limit=200{}", if cursor.is_empty() { String::new() } else { format!("&cursor={}", enc(&cursor)) });
        let b = kget("/portfolio/positions", &q)?;
        for m in b.get("market_positions").and_then(|x| x.as_array()).cloned().unwrap_or_default() {
            let t = m.get("ticker").and_then(|x| x.as_str()).unwrap_or("");
            let p = num(m.get("position_fp").or(m.get("position")));
            if p != 0.0 { println!("kalshi position {} {}{}", t, p, if crypto_k(t) { "" } else { " (not a crypto series; ignored)" }); if crypto_k(t) { flat = false; kpos += 1; } }
        }
        cursor = b.get("cursor").and_then(|x| x.as_str()).unwrap_or("").to_string();
        pages += 1;
        if cursor.is_empty() || pages >= 10 { break; }
    }
    let b = kget("/portfolio/orders", "status=resting&limit=200")?;
    let mut kres = 0;
    for o in b.get("orders").and_then(|x| x.as_array()).cloned().unwrap_or_default() {
        let t = o.get("ticker").and_then(|x| x.as_str()).unwrap_or("");
        if crypto_k(t) { kres += 1; flat = false; println!("kalshi resting order {} {}", t, o.get("side").and_then(|x| x.as_str()).unwrap_or("")); }
    }
    println!("kalshi: {} crypto positions, {} crypto resting orders", kpos, kres);
    // ---- Polymarket US
    let ps = Signer::pm_from_b64(&rd(&raw["pm_us"], "key_id_path")?, &rd(&raw["pm_us"], "secret_key_path")?)?;
    let host = pm_rust::live::pm::API_HOST;
    let mut ph = KeepAlive::new(vec![host], "pmr-flat-check/1.0", 30.0);
    let path = "/v1/portfolio/positions";
    let r = ph.call("GET", host, path, &ps.header_pairs(now_ms(), "GET", path), None, 15.0).map_err(|e| format!("PM US positions: {}", e.0))?;
    if r.status != 200 { return Err(format!("PM US positions HTTP {}", r.status)); }
    let mut ppos = 0;
    if let Some(m) = r.body.get("positions").and_then(|x| x.as_object()) {
        for (slug, p) in m {
            let n = if p.get("netPositionDecimal").map_or(false, |x| !x.is_null()) { num(p.get("netPositionDecimal")) } else { num(p.get("netPosition")) };
            if n != 0.0 { println!("pm position {} {}{}", slug, n, if crypto_p(slug) { "" } else { " (not crypto; ignored)" }); if crypto_p(slug) { flat = false; ppos += 1; } }
        }
    }
    println!("pm us: {} crypto positions", ppos);
    println!("{}", if flat { "FLAT" } else { "NOT FLAT" });
    Ok(flat)
}
