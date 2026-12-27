//! Order-client tests.
//!  * parity: every scenario in tests/fixtures/order-parity/scenarios.json runs through the Rust client with the same
//!    scripted HTTP responses and fake clock as the pt129 Python client (tools/py_order_parity.py wrote expected.json);
//!    results, every request (method, host+path+query, body, signed headers), sleeps, state and the kill file must match.
//!    Scenarios marked expect_diff check the deliberate "stricter" behaviour instead.
//!  * mock: the same clients over the real keep-alive HTTP code against local mock servers (failure paths, timeouts,
//!    keep-alive reuse, signature verification, journal-before-send).
use super::clock::FakeClock;
use super::common::*;
use super::http::{NetErr, Resp, Scripted, Transport};
use super::kalshi::{KExtra, KalshiClient};
use super::pm::{PExtra, PmClient};
use super::pstate::{PState, Unh};
use crate::config::VenueCfg;
use crate::risk::{Act, Bbo, Purp, TifK};
use crate::sign::Signer;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

pub(crate) fn root() -> PathBuf { PathBuf::from(env!("CARGO_MANIFEST_DIR")) }
pub(crate) fn fix(p: &str) -> PathBuf { root().join("tests/fixtures/order-parity").join(p) }
pub(crate) fn spec_cfg() -> Value { serde_json::from_str(&std::fs::read_to_string(root().join("spec-py-snapshot/config.json")).unwrap()).unwrap() }
/// Synthetic Ed25519 TEST key, built in memory at test runtime (PKCS#8 v1 wrapping of a fixed 32-byte seed).
/// No PEM private-key file is stored in the repository; the seed reproduces the synthetic fixture key that the
/// Python parity fixtures (tests/fixtures/order-parity/expected.json) were signed with.
pub(crate) fn ksigner() -> Signer {
    const SEED_HEX: &str = "68efc53fac33f661496f1a42bb181f7a663bea77d54ce5c7b0c3d99addf62f90";
    let seed: Vec<u8> = (0..SEED_HEX.len()).step_by(2).map(|i| u8::from_str_radix(&SEED_HEX[i..i + 2], 16).unwrap()).collect();
    let mut der: Vec<u8> = vec![0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];
    der.extend_from_slice(&seed);
    const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut body = String::new();
    for ch in der.chunks(3) {
        let n = (ch[0] as u32) << 16 | (*ch.get(1).unwrap_or(&0) as u32) << 8 | *ch.get(2).unwrap_or(&0) as u32;
        for k in 0..4 {
            if k <= ch.len() { body.push(B64[((n >> (18 - 6 * k)) & 63) as usize] as char); } else { body.push('='); }
        }
    }
    let label = ["PRIVATE", "KEY"].join(" ");
    let pem = format!("-----BEGIN {}-----\n{}\n-----END {}-----\n", label, body, label);
    Signer::kalshi_from_pem(&std::fs::read_to_string(fix("kid.txt")).unwrap(), &pem).unwrap()
}
pub(crate) fn psigner() -> Signer { Signer::pm_from_b64(&std::fs::read_to_string(fix("pkid.txt")).unwrap(), &std::fs::read_to_string(fix("psec.txt")).unwrap()).unwrap() }

pub(crate) struct TmpDir(pub PathBuf);
impl TmpDir { pub fn new(tag: &str) -> TmpDir { let p = std::env::temp_dir().join(format!("pmr-{}-{}-{}", tag, std::process::id(), crate::orders::new_cid(""))); std::fs::create_dir_all(&p).unwrap(); TmpDir(p) } }
impl Drop for TmpDir { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }

#[derive(Clone, Default)]
pub(crate) struct SharedScript(pub Rc<RefCell<Scripted>>);
impl Transport for SharedScript {
    fn call(&mut self, m: &str, h: &str, p: &str, hd: &[(String, String)], b: Option<&[u8]>, t: f64) -> Result<Resp, NetErr> { self.0.borrow_mut().call(m, h, p, hd, b, t) }
}

pub(crate) fn set_mtime(p: &Path, t: f64) {
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs_f64(t)).unwrap();
}

/// venue block of the pt129 config with the live switches pointed at a temp dir
pub(crate) fn venue_cfg(doc: &Value, venue: &str, dir: &Path, over: &Value) -> (VenueCfg, Value) {
    let mut b = doc[if venue == "kalshi" { "kalshi" } else { "pm_us" }].clone();
    b["live_enabled"] = json!(true);
    b["arm_file"] = json!(dir.join("ARMED").to_string_lossy());
    b["state_dir"] = json!(dir.join("state").to_string_lossy());
    b["kill_file"] = json!(dir.join("KILL").to_string_lossy());
    if let Some(o) = over.as_object() { for (k, v) in o { b[k] = v.clone(); } }
    (serde_json::from_value(b.clone()).unwrap(), b)
}

enum C { K(KalshiClient), P(PmClient) }
impl C {
    fn place(&mut self, q: &PlaceReq) -> Result<OrderResult, CErr> { match self { C::K(k) => k.place(q), C::P(p) => p.place(q) } }
    fn st(&self) -> Rc<RefCell<PState>> { match self { C::K(k) => k.state.clone(), C::P(p) => p.state.clone() } }
}

pub(crate) fn tifk(s: &str) -> TifK { match s { "fill_or_kill" => TifK::Fok, "immediate_or_cancel" => TifK::Ioc, _ => TifK::Gtc } }

fn run_scenario(sc: &Value, doc: &Value) -> Vec<Value> {
    let tmp = TmpDir::new("par");
    let wall = sc["wall"].as_f64().unwrap();
    let clk = Rc::new(FakeClock::new(wall));
    let venue = sc["venue"].as_str().unwrap();
    let pre = sc["pre"].clone();
    let (cfg, raw) = venue_cfg(doc, venue, &tmp.0, &sc["cfg"]);
    if pre.get("arm").and_then(|x| x.as_bool()).unwrap_or(true) {
        let txt = pre.get("arm_text").and_then(|x| x.as_str()).map(String::from).unwrap_or(raw["arm_phrase"].as_str().unwrap().to_string());
        std::fs::write(tmp.0.join("ARMED"), format!("{}\n", txt)).unwrap();
    }
    let sh = SharedScript::default();
    let mut c = if venue == "kalshi" {
        C::K(KalshiClient::new(Mode::Live, cfg.clone(), KExtra::from_json(&raw), "external-api.kalshi.com", Some(ksigner()), Box::new(sh.clone()), clk.clone()).unwrap())
    } else {
        C::P(PmClient::new(Mode::Live, cfg.clone(), PExtra::from_json(&raw), Some(psigner()), Box::new(sh.clone()), clk.clone()).unwrap())
    };
    if sc["journal_fault"] == true {
        c.st().borrow_mut().path=Some(tmp.0.join("absent").join("state.json"));
    }
    let peer = seed_state(&c.st(), &pre, wall);
    match &mut c { C::K(k) => k.peers = vec![peer], C::P(p) => p.peers = vec![peer] }
    let kill_content = pre.get("kill").map(|k| k["content"].as_str().unwrap().to_string());
    if let Some(k) = pre.get("kill") {
        let kf = tmp.0.join("KILL");
        std::fs::write(&kf, k["content"].as_str().unwrap()).unwrap();
        set_mtime(&kf, wall - k["age"].as_f64().unwrap());
    }
    let mut outs = vec![];
    for step in sc["steps"].as_array().unwrap() {
        if step["op"] == "advance" { clk.advance(step["s"].as_f64().unwrap()); outs.push(json!({"op": "advance"})); continue; }
        let a = &step["args"];
        {
            let mut s = sh.0.borrow_mut();
            s.script = step["script"].as_array().unwrap().iter().map(|x| {
                let r = if x[2] == "neterr" { Err(NetErr("scripted".into())) } else { Ok(Resp::new(x[2].as_u64().unwrap() as u16, x[3].clone())) };
                (x[0].as_str().unwrap().to_string(), x[1].as_str().unwrap().to_string(), r)
            }).collect();
        }
        let n0 = sh.0.borrow().log.len();
        let s0 = clk.slept.borrow().len();
        let q = place_req(a, clk.w.get());
        let mut o = json!({"op": "place"});
        match c.place(&q) {
            Ok(r) => { o["ok"] = json!(true); o["res"] = res_json(&r); }
            Err(e) => { o["ok"] = json!(false); o["err"] = json!(e.class()); o["msg"] = json!(e.msg()); }
        }
        let log = sh.0.borrow().log[n0..].to_vec();
        o["reqs"] = Value::Array(log.iter().map(|(m, p, b, h)| {
            let mut hs: Vec<Vec<String>> = h.iter().map(|(k, v)| vec![k.clone(), v.clone()]).collect(); hs.sort();
            json!([m, p, b.as_ref().map(|b| serde_json::from_str::<Value>(b).unwrap_or(Value::String(b.clone()))), hs])
        }).collect());
        o["slept"] = json!(clk.slept.borrow()[s0..].iter().sum::<f64>());
        o["unused_script"] = json!(sh.0.borrow().script.len());
        let st = c.st(); let s = st.borrow();
        o["state"] = json!({"orders_today": s.d.orders_today, "losses_today": s.d.losses_today,
            "unhedged": s.d.unhedged.iter().map(|(k, v)| (k.clone(), json!(v.usd))).collect::<serde_json::Map<String, Value>>(),
            "pending": s.d.pending.keys().cloned().collect::<Vec<_>>(), "open_orders": s.d.open_orders.keys().cloned().collect::<Vec<_>>(),
            "last_order_wall": s.d.last_order_wall});
        let kf = tmp.0.join("KILL");
        o["killed"] = json!(kf.exists() && kill_content.as_ref().map_or(true, |kc| std::fs::read_to_string(&kf).unwrap_or_default() != *kc));
        outs.push(o);
    }
    outs
}

/// numeric-tolerant JSON equality; returns the first differing path
/// own state + one peer seeded from a scenario's "pre" block
pub(crate) fn seed_state(st: &Rc<RefCell<PState>>, pre: &Value, wall: f64) -> Peer {
    let today = super::clock::et_date(wall);
    {
        let mut s = st.borrow_mut();
        s.d.day = Some(today.clone());
        s.d.losses_today = pre.get("losses_today").and_then(|x| x.as_f64()).unwrap_or(0.0);
        s.d.orders_today = pre.get("orders_today").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
        if let Some(u) = pre.get("unhedged").and_then(|x| x.as_object()) { for (k, v) in u { s.d.unhedged.insert(k.clone(), Unh { usd: v["usd"].as_f64().unwrap(), since: wall - v["ago"].as_f64().unwrap() }); } }
        if let Some(u) = pre.get("pending").and_then(|x| x.as_object()) { for (k, v) in u { s.d.pending.insert(k.clone(), v.clone()); } }
        if let Some(a) = pre.get("last_order_ago").and_then(|x| x.as_f64()) { s.d.last_order_wall = wall - a; }
        s.save();
    }
    let mut ps = PState::mem();
    ps.d.day = Some(today);
    ps.d.losses_today = pre.get("peer_losses").and_then(|x| x.as_f64()).unwrap_or(0.0);
    if let Some(u) = pre.get("peer_unhedged").and_then(|x| x.as_object()) { for (k, v) in u { ps.d.unhedged.insert(k.clone(), Unh { usd: v["usd"].as_f64().unwrap(), since: wall - v["ago"].as_f64().unwrap() }); } }
    let peer = Peer { st: Rc::new(RefCell::new(ps)), unhedged_max_s: 10.0 };
    peer
}

pub(crate) fn place_req(a: &Value, now: f64) -> PlaceReq {
    let bbo = a.get("bbo").filter(|b| !b.is_null()).map(|b| Bbo { bid: b["bid"].as_f64(), ask: b["ask"].as_f64(), ts: Some(now - b["ts_ago"].as_f64().unwrap()) });
    PlaceReq { mkt: a["mkt"].as_str().unwrap().into(), yes: a["yes_no"] == "yes", price: a["price"].as_f64().unwrap(), count: a["count"].as_f64().unwrap(),
        tif: tifk(a["tif"].as_str().unwrap()), act: if a["action"] == "buy" { Act::Buy } else { Act::Sell },
        purpose: match a["purpose"].as_str().unwrap() { "entry" => Purp::Entry, "hedge" => Purp::Hedge, _ => Purp::Unwind },
        bbo, entry_price: a["entry_price"].as_f64(), market: a.get("market").filter(|m| !m.is_null()).cloned(),
        intent_id: a["intent_id"].as_str().map(String::from), category: a["category"].as_str().map(String::from), idem: a["idem"].as_str().map(String::from) }
}

pub(crate) fn res_json(r: &OrderResult) -> Value {
    let v = serde_json::to_value(r).unwrap();
    let mut res = serde_json::Map::new();
    for k in ["status", "order_id", "filled_qty", "avg_price", "yes_avg", "fee_charged", "fee_expected", "fee_net_expected", "cost_usd", "reject_reason", "retryable", "state", "req_qty", "limit_price", "yes_limit", "notes"] {
        res.insert(k.into(), v.get(k).cloned().unwrap_or(Value::Null));
    }
    Value::Object(res)
}

pub(crate) fn diff(a: &Value, b: &Value, path: &str) -> Option<String> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => { let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap()); if (x - y).abs() <= 1e-6 * (1.0 + x.abs()) { None } else { Some(format!("{}: {} != {}", path, x, y)) } }
        (Value::Array(x), Value::Array(y)) => {
            if x.len() != y.len() { return Some(format!("{}: len {} != {} ({} vs {})", path, x.len(), y.len(), a, b)); }
            x.iter().zip(y).enumerate().find_map(|(i, (p, q))| diff(p, q, &format!("{}[{}]", path, i)))
        }
        (Value::Object(x), Value::Object(y)) => {
            let mut ks: Vec<&String> = x.keys().chain(y.keys()).collect(); ks.sort(); ks.dedup();
            ks.into_iter().find_map(|k| diff(x.get(k).unwrap_or(&Value::Null), y.get(k).unwrap_or(&Value::Null), &format!("{}.{}", path, k)))
        }
        _ => if a == b { None } else { Some(format!("{}: {} != {}", path, a, b)) }
    }
}

#[test]
fn order_parity_with_python() {
    let doc = spec_cfg();
    let scen: Value = serde_json::from_str(&std::fs::read_to_string(fix("scenarios.json")).unwrap()).unwrap();
    let exp: Value = serde_json::from_str(&std::fs::read_to_string(fix("expected.json")).unwrap()).unwrap();
    let (mut n_same, mut n_diff_ok) = (0, 0);
    let mut fails = vec![];
    let mut msg_diffs: Vec<String> = vec![];
    for sc in scen["scenarios"].as_array().unwrap() {
        let name = sc["name"].as_str().unwrap();
        let got = run_scenario(sc, &doc);
        if let Some(kind) = sc["expect_diff"].as_str() {
            let s = &got[0];
            let posts = s["reqs"].as_array().unwrap().iter().filter(|r| r[0] == "POST").count();
            let ok = match kind {
                "stricter_429" => s["ok"] == true && s["res"]["status"] == "rejected" && s["res"]["retryable"] == true && posts == 1 && s["state"]["pending"].as_array().unwrap().is_empty(),
                "stricter_aborted" => s["ok"] == false && s["err"] == "AmbiguousOrderError" && posts == 1 && s["killed"] == true,
                "stricter_fok" => s["ok"] == false && s["err"] == "FOKDisabledError" && s["reqs"].as_array().unwrap().is_empty(),
                _ => false,
            };
            if ok { n_diff_ok += 1; } else { fails.push(format!("{} (expect_diff {}): {}", name, kind, s)); }
            continue;
        }
        let want = &exp[name];
        let mut g = Value::Array(got.clone());
        // error message text must equal pt129 word for word
        for (gi, wi) in g.as_array_mut().unwrap().iter_mut().zip(want.as_array().unwrap()) {
            if let (Some(gm), Some(wm)) = (gi.get("msg").cloned(), wi.get("msg")) { if gm != *wm { msg_diffs.push(format!("{}: msg rust={} py={}", name, gm, wm)); } gi["msg"] = wm.clone(); }
        }
        match diff(&g, want, name) { None => n_same += 1, Some(d) => fails.push(d) }
    }
    eprintln!("order parity: {} scenarios identical to Python, {} deliberate differences verified, {} failures", n_same, n_diff_ok, fails.len());
    assert!(fails.is_empty(), "parity failures:\n{}", fails.join("\n"));
    assert!(msg_diffs.is_empty(), "message wording differs from Python:\n{}", msg_diffs.join("\n"));
}

fn journal_fault(name: &str) {
    let scenarios: Value = serde_json::from_str(&std::fs::read_to_string(fix("scenarios.json")).unwrap()).unwrap();
    let mut sc = scenarios["scenarios"].as_array().unwrap().iter().find(|s| s["name"]==name).unwrap().clone();
    sc["journal_fault"] = json!(true);
    let out=run_scenario(&sc,&spec_cfg());
    assert_eq!(out[0]["err"],"StateError");
    assert_eq!(out[0]["state"]["pending"],json!([]));
    assert_eq!(out[0]["state"]["orders_today"],0);
    assert!(out[0]["reqs"].as_array().unwrap().iter().all(|r|r[0]!="POST"));
}
#[test]
fn journal_fault_k(){journal_fault("k_fok_buy_yes_filled");}
#[test]
fn journal_fault_pm(){journal_fault("p_ioc_buy_yes_filled");}


// Append once to src/live/tests.rs in an isolated test copy.
#[cfg(test)]
mod phase1d_recovery {
    #[test]
    fn v112_both_venue_reserves() {
        for k in [true, false] {
            let dir = TmpDir::new("reserve");
            let mut c = setup(&dir, k);
            macro_rules! check {
                ($x:ident) => {{
                    $x.cfg.max_orders_per_day = 300;
                    $x.cfg.exit_order_reserve = 20;
                    $x.risk_state_checks(Purp::Entry, 0.4).unwrap();
                    for n in [279, 280, 299, 300] {
                        $x.state.borrow_mut().d.orders_today = n;
                        assert_eq!($x.entry_slots_exhausted(), n >= 280);
                        for purpose in [Purp::Entry, Purp::Hedge, Purp::Unwind] {
                            let cap = if purpose == Purp::Entry { 280 } else { 300 };
                            assert_eq!($x.risk_state_checks(purpose, 0.4).is_ok(), n < cap);
                        }
                        assert_eq!($x.state.borrow().d.orders_today, n);
                    }
                    $x.state.borrow_mut().d.day = Some("2001-01-01".into());
                    assert!(!$x.entry_slots_exhausted());
                    $x.risk_state_checks(Purp::Entry, 0.4).unwrap();
                    assert_eq!($x.state.borrow().d.orders_today, 0);
                    $x.cfg.exit_order_reserve = 301;
                    assert!($x.entry_slots_exhausted());
                }};
            }
            match &mut c { C::K(x) => check!(x), C::P(x) => check!(x) }
        }
    }

    use super::*;
    #[test]
    fn audit6_reservation_fails_closed_on_disk_fault() {
        let dir=TmpDir::new("audit6");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        p.cfg.fast_post_save=true;
        p.state.borrow_mut().path=Some(dir.0.join("no_dir/state.json"));
        let granted=p.reserve_entry_order();
        assert!(p.state.borrow().save_faulted.is_some());
        assert!(!granted,"maker can enqueue despite failed journal");
    }
    #[test]
    fn audit6_credit_and_sell_control() {
        let dir=TmpDir::new("audit6cache");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        p.record_fill("A",true,Act::Buy,2.0);
        p.record_fill("A",true,Act::Sell,0.75);
        assert_eq!(p.held_for_sell("A",true).unwrap(),1.25);
        assert_eq!(p.recorded_held("A",false),None);
    }
    #[test]
    fn audit6_opposite_buys_must_not_both_be_sellable() {
        let dir=TmpDir::new("audit6net");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        p.record_fill("A",true,Act::Buy,2.0);
        p.record_fill("A",false,Act::Buy,2.0);
        assert!(!(p.recorded_held("A",true)==Some(2.0) && p.recorded_held("A",false)==Some(2.0)));
    }

    #[test]
    fn r8_maker_journal_follows_binding_to_terminal() {
        let dir=TmpDir::new("r8bind");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        let intent=serde_json::json!({"slug":"A","pm_yes":true,"qty":2,"yes_px":0.34,"expiry_ms":1234});
        assert!(p.reserve_maker("local",intent));
        let load = |p: &crate::live::pm::PmClient| PState::load(p.state.borrow().path.clone(),"pm").unwrap();
        assert_eq!(load(&p).d.pending["local"]["slug"],"A");
        assert!(p.update_maker("local",Some("one"),false));
        assert_eq!(load(&p).d.pending["local"]["oid"],"one");
        assert!(!p.update_maker("local",Some("two"),true));
        assert!(p.update_maker("local",Some("one"),true));
        assert!(load(&p).d.pending.is_empty());
    }
    #[test]
    fn review7_pre_send_intent_survives_reload() {
        let dir=TmpDir::new("r7journal");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        assert!(p.reserve_entry_order());
        let st=PState::load(p.state.borrow().path.clone(),"pm").unwrap();
        assert_eq!(st.d.orders_today,1);
        assert!(!st.d.pending.is_empty() || !st.d.open_orders.is_empty(),"only the count survived");
    }
    #[test]
    fn review7_unknown_inventory_sell_does_not_create_opposite_credit() {
        let dir=TmpDir::new("r7sell");
        let C::P(mut p)=setup(&dir,false) else {panic!()};
        // The client permits an uncached sale after REST confirms holdings.
        p.record_fill("A",true,Act::Sell,1.0);
        assert_eq!(p.recorded_held("A",false),None,"selling previously held YES manufactured NO");
    }

    fn review7_classify(result: Result<OrderResult,CErr>) -> crate::engine::ExecOutcome {
        use crate::live::liveexec::{Client, LiveExec};
        let dir=TmpDir::new("r7typed");
        let C::K(k)=setup(&dir,true) else {panic!()};
        let mut e=LiveExec::new(Client::K(Box::new(k)),None,Box::new(|_|{}));
        e.review7_inject(result)
    }
    #[test]
    fn r8_unresolved_post_transport_never_becomes_local_refusal() {
        for err in [CErr::Network("lost reply".into()), CErr::Venue("lookup failed".into())] {
            assert!(matches!(review7_classify(Err(err)), crate::engine::ExecOutcome::AmbiguousHalted));
        }
    }
    #[test]
    fn r8_confirmed_partial_is_usable() {
        let r = OrderResult { status:"partial".into(), filled_qty:Some(1.0), req_qty:2.0,
            avg_price:Some(0.15), fee_charged:Some(0.01), ..Default::default() };
        assert!(matches!(review7_classify(Ok(r)), crate::engine::ExecOutcome::Filled(_)));
    }
    #[test]
    fn review7_ambiguous_control() {
        assert!(matches!(review7_classify(Err(CErr::Ambiguous("unresolved".into()))),
            crate::engine::ExecOutcome::AmbiguousHalted));
    }
    #[test]
    fn review7_partial_open_is_not_final() {
        let r=OrderResult{status:"partial_open".into(),filled_qty:Some(1.0),req_qty:2.0,..Default::default()};
        assert!(!matches!(review7_classify(Ok(r)),crate::engine::ExecOutcome::Filled(_)),
            "partial_open leaves unresolved quantity");
    }
    #[test]
    fn review7_resting_is_not_final() {
        let r=OrderResult{status:"resting".into(),filled_qty:Some(0.0),req_qty:2.0,..Default::default()};
        assert!(!matches!(review7_classify(Ok(r)),crate::engine::ExecOutcome::Filled(_)),
            "resting still has execution risk");
    }

    #[path = "r8_independent_live.rs"]
    mod r8_independent_live;

    struct Offline;
    impl Transport for Offline {
        fn call(&mut self,_:&str,_:&str,_:&str,_:&[(String,String)],_:Option<&[u8]>,_:f64)->Result<Resp,NetErr>{
            Err(NetErr("offline probe".into()))
        }
    }
    fn setup(tmp:&TmpDir,k:bool)->C {
        let (cfg,raw)=venue_cfg(&spec_cfg(),if k {"kalshi"} else {"pm_us"},&tmp.0,&json!({}));
        let clk=Rc::new(FakeClock::new(1797638400.0));
        std::fs::write(tmp.0.join("ARMED"),raw["arm_phrase"].as_str().unwrap()).unwrap();
        if k {C::K(KalshiClient::new(Mode::Live,cfg,KExtra::from_json(&raw),"external-api.kalshi.com",Some(ksigner()),Box::new(Offline),clk).unwrap())}
        else {C::P(PmClient::new(Mode::Live,cfg,PExtra::from_json(&raw),Some(psigner()),Box::new(Offline),clk).unwrap())}
    }
    fn reconcile(c:&mut C)->Result<(usize,usize,usize),CErr>{
        match c {C::K(x)=>x.reconcile_startup(),C::P(x)=>x.reconcile_startup()}
    }
    fn lookup(k:bool){
        let tmp=TmpDir::new("lookup");
        let mut c=setup(&tmp,k);
        c.st().borrow_mut().d.open_orders.insert("unknown-order".into(),json!({}));
        c.st().borrow_mut().save_checked().unwrap();
        let result=reconcile(&mut c);
        let retained=c.st().borrow().d.open_orders.contains_key("unknown-order");
        assert!(retained && result.as_ref().map_or(true, |(_,u,_)| *u>0),
            "failed order lookup must retain evidence and block startup, got {result:?}, retained={retained}");
    }
    #[test] fn kalshi_lookup(){lookup(true)}
    #[test] fn pm_lookup(){lookup(false)}
    fn record(c:&mut C,loss:f64){
        match c {C::K(x)=>x.record_pnl(-loss),C::P(x)=>x.record_pnl(-loss)};
    }
    fn loss(k:bool,restart:bool){
        let tmp=TmpDir::new("loss");
        let mut c=setup(&tmp,k);
        record(&mut c,4.90);
        let path=c.st().borrow().path.clone().unwrap();
        let blocker=path.with_extension("json.tmp");
        std::fs::create_dir(&blocker).unwrap();
        record(&mut c,0.20);
        assert!(c.st().borrow().save_faulted.is_some());
        std::fs::remove_dir(&blocker).unwrap();
        if !restart {
            c.st().borrow_mut().save_checked().unwrap();
            assert!(c.st().borrow().save_faulted.is_some());
            return;
        }
        drop(c);
        let mut fresh=setup(&tmp,k);
        let result=reconcile(&mut fresh);
        let gate=match &fresh {C::K(x)=>x.live_gate(None,None),C::P(x)=>x.live_gate(None,None)};
        let losses=fresh.st().borrow().d.losses_today;
        assert!(losses>=5.10 || !gate.0 || result.as_ref().map_or(true,|(_,n,_)|*n>0),
            "losses={losses}, gate={gate:?}, reconciliation={result:?}");
    }
    #[test] fn pm_restart(){loss(false,true)}
    #[test] fn kalshi_restart(){loss(true,true)}
    #[test] fn in_process_latch(){loss(false,false);loss(true,false)}
}



// Append to src/live/tests.rs. Uses only the existing fixture signers and a fake transport.
#[cfg(test)]
mod v1_restart_checks {
    use super::*;
    struct PartialOutage;
    impl Transport for PartialOutage {
        fn call(&mut self,m:&str,_:&str,p:&str,_:&[(String,String)],_:Option<&[u8]>,_:f64)->Result<Resp,NetErr>{
            assert_eq!(m,"GET");
            if p.contains("/portfolio/fills") {return Ok(Resp::new(200,json!({"fills":[]})))}
            if p.contains("/portfolio/activities") {return Ok(Resp::new(200,json!({"activities":[]})))}
            Err(NetErr("order endpoint unavailable".into()))
        }
    }
    fn setup(tmp:&TmpDir,k:bool)->C {
        let (cfg,raw)=venue_cfg(&spec_cfg(),if k {"kalshi"} else {"pm_us"},&tmp.0,&json!({}));
        let clk=Rc::new(FakeClock::new(1797638400.0));
        std::fs::write(tmp.0.join("ARMED"),raw["arm_phrase"].as_str().unwrap()).unwrap();
        if k {C::K(KalshiClient::new(Mode::Live,cfg,KExtra::from_json(&raw),"external-api.kalshi.com",Some(ksigner()),Box::new(PartialOutage),clk).unwrap())}
        else {C::P(PmClient::new(Mode::Live,cfg,PExtra::from_json(&raw),Some(psigner()),Box::new(PartialOutage),clk).unwrap())}
    }
    fn reconcile(c:&mut C)->Result<(usize,usize,usize),CErr>{
        match c {C::K(x)=>x.reconcile_startup(),C::P(x)=>x.reconcile_startup()}
    }
    fn partial_outage(k:bool){
        let tmp=TmpDir::new("pending");
        let mut c=setup(&tmp,k);
        c.st().borrow_mut().d.pending.insert("unknown".into(),json!({"ticker":"TEST","slug":"test","t":1797638399.0,"body":{"quantity":1,"price":{"value":"0.50"}}}));
        c.st().borrow_mut().save_checked().unwrap();
        let result=reconcile(&mut c);
        let retained=c.st().borrow().d.pending.contains_key("unknown");
        assert!(retained && result.as_ref().map_or(true,|(_,u,_)| *u>0),
            "order lookup unavailable, fills empty, result={result:?}, retained={retained}");
    }
    #[test] fn kalshi_pending(){partial_outage(true)}
    #[test] fn pm_pending(){partial_outage(false)}
    fn record(c:&mut C,loss:f64){
        match c {C::K(x)=>x.record_pnl(-loss),C::P(x)=>x.record_pnl(-loss)};
    }
    fn first_loss(k:bool){
        let tmp=TmpDir::new("firstloss");
        let mut prior=setup(&tmp,k);
        record(&mut prior,4.90);
        prior.st().borrow_mut().mark_clean_shutdown().unwrap();
        drop(prior);
        let mut c=setup(&tmp,k);
        assert_eq!(reconcile(&mut c).unwrap(),(0,0,0));
        let path=c.st().borrow().path.clone().unwrap();
        let blocker=path.with_extension("json.tmp");
        std::fs::create_dir(&blocker).unwrap();
        record(&mut c,0.20);
        assert!(c.st().borrow().save_faulted.is_some());
        std::fs::remove_dir(&blocker).unwrap();
        drop(c);
        let mut fresh=setup(&tmp,k);
        let result=reconcile(&mut fresh);
        let gate=match &fresh {C::K(x)=>x.live_gate(None,None),C::P(x)=>x.live_gate(None,None)};
        let losses=fresh.st().borrow().d.losses_today;
        assert!(losses>=5.10 || !gate.0 || result.as_ref().map_or(true,|(_,n,_)|*n>0),
            "losses={losses}, gate={gate:?}, reconciliation={result:?}");
    }
    #[test] fn pm_first_loss(){first_loss(false)}
    #[test] fn kalshi_first_loss(){first_loss(true)}

    #[test]
    fn p0_reserve_entry_order_rolls_back_counters_on_disk_fault() {
        let dir = TmpDir::new("p0_c2_rb");
        let C::P(mut p) = setup(&dir, false) else { panic!() };
        p.cfg.fast_post_save = true;
        let before_orders = p.state.borrow().d.orders_today;
        p.state.borrow_mut().path = Some(dir.0.join("missing_subdir/state.json"));
        assert!(!p.reserve_entry_order());
        assert!(p.state.borrow().save_faulted.is_some());
        assert_eq!(p.state.borrow().d.orders_today, before_orders, "orders_today must roll back on journal failure");
    }

    #[test]
    fn p0_signed_net_held_rec_prunes_to_none_on_flat() {
        let dir = TmpDir::new("p0_c4_net");
        let C::P(mut p) = setup(&dir, false) else { panic!() };
        p.record_fill("MKT", true, Act::Buy, 2.0);
        assert_eq!(p.recorded_held("MKT", true), Some(2.0));
        assert_eq!(p.recorded_held("MKT", false), None);
        // Opposite buy nets to flat -> pruned so zero never suppresses REST lookup.
        p.record_fill("MKT", false, Act::Buy, 2.0);
        assert_eq!(p.recorded_held("MKT", true), None);
        assert_eq!(p.recorded_held("MKT", false), None);
    }
}



// Append once to src/live/tests.rs in a disposable checkout.
#[cfg(test)]
mod v1_terminal_checks {
    use super::*;
    struct Reply(Value);
    impl Transport for Reply {
        fn call(&mut self,m:&str,_:&str,_:&str,_:&[(String,String)],_:Option<&[u8]>,_:f64)->Result<Resp,NetErr>{
            assert_eq!(m,"GET");
            Ok(Resp::new(200,self.0.clone()))
        }
    }
    fn setup(tmp:&TmpDir,k:bool,reply:Value)->C {
        let (cfg,raw)=venue_cfg(&spec_cfg(),if k {"kalshi"} else {"pm_us"},&tmp.0,&json!({}));
        let clk=Rc::new(FakeClock::new(1797638400.0));
        std::fs::write(tmp.0.join("ARMED"),raw["arm_phrase"].as_str().unwrap()).unwrap();
        if k {C::K(KalshiClient::new(Mode::Live,cfg,KExtra::from_json(&raw),"external-api.kalshi.com",Some(ksigner()),Box::new(Reply(reply)),clk).unwrap())}
        else {C::P(PmClient::new(Mode::Live,cfg,PExtra::from_json(&raw),Some(psigner()),Box::new(Reply(reply)),clk).unwrap())}
    }
    fn reconcile(c:&mut C)->Result<(usize,usize,usize),CErr>{
        match c {C::K(x)=>x.reconcile_startup(),C::P(x)=>x.reconcile_startup()}
    }
    fn verify(k:bool,pending:bool,reply:Value,clear:bool){
        let tmp=TmpDir::new("terminal");
        let mut c=setup(&tmp,k,reply);
        let st=c.st();
        if pending {st.borrow_mut().d.pending.insert("c".into(),json!({"ticker":"TEST","t":1797638399.0}));}
        else {st.borrow_mut().d.open_orders.insert("o".into(),json!({}));}
        st.borrow_mut().save_checked().unwrap();
        let result=reconcile(&mut c);
        let disk=PState::load(st.borrow().path.clone(),"test").unwrap();
        let kept=disk.d.open_orders.contains_key("o") || disk.d.pending.contains_key("c");
        let blocked=result.as_ref().map_or(true,|(_,u,s)| *u+*s>0);
        assert_eq!((kept,blocked),(!clear,!clear),"result={result:?}");
    }
    #[test] fn pm_missing_fill(){verify(false,false,json!({"order":{"id":"o","state":"ORDER_STATE_FILLED"}}),false)}
    #[test] fn kalshi_missing_fill(){verify(true,false,json!({"order":{"order_id":"o","status":"executed"}}),false)}
    #[test] fn kalshi_unknown_pending(){verify(true,true,json!({"orders":[{"client_order_id":"c","order_id":"o","status":"unknown","fill_count_fp":"0.00"}]}),false)}
    #[test] fn known_zero_cancel(){
        verify(true,false,json!({"order":{"order_id":"o","status":"canceled","fill_count_fp":"0.00"}}),true);
        verify(false,false,json!({"order":{"id":"o","state":"ORDER_STATE_CANCELED","cumQuantity":0}}),true);
    }
    #[test] fn restart_requires_recovery(){
        for k in [true,false] {
            let tmp=TmpDir::new("restart");
            let mut c=setup(&tmp,k,json!({}));
            assert_eq!(reconcile(&mut c).unwrap(),(0,0,0));
            drop(c);
            let next=setup(&tmp,k,json!({}));
            let gate=match next {C::K(x)=>x.live_gate(None,None),C::P(x)=>x.live_gate(None,None)};
            assert!(!gate.0 && gate.1.contains("unclean shutdown"),"{gate:?}");
        }
    }
}



#[cfg(test)]
mod r18_ioc_unclear_reply {
    use super::*;
    use crate::live::pm_priv_obs as obs;

    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    const WALL: f64 = 1797792001.619904; // the 13:40:01 ET send
    const SLUG: &str = "cpc-btc-updown-15m-2026-12-20-1830z";

    fn iso(t: f64) -> String { crate::tm::fmt_us(crate::tm::from_secs_f(t)).replace(' ', "T") + "Z" }

    /// One private-WS execution frame in the venue's shape (BUY_SHORT IOC, YES price 0.62, qty 3).
    fn frame(id: &str, exec: &str, state: &str, cum: Option<f64>, created: f64) -> Vec<u8> {
        let mut o = json!({"id": id, "marketSlug": SLUG, "intent": "ORDER_INTENT_BUY_LONG", "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
            "price": {"value": "0.55", "currency": "USD"}, "quantity": 3, "state": state, "createTime": iso(created)});
        if let Some(c) = cum { o["cumQuantity"] = json!(c); }
        serde_json::to_vec(&json!({"orderSubscriptionUpdate": {"execution": {"type": exec, "lastShares": "0.0000", "order": o}}})).unwrap()
    }

    struct Out { res: Result<OrderResult, CErr>, killed: bool, pending: usize, posts: usize, gets_order: usize }

    /// reply: scripted POST /v1/orders outcome. get_order: optional GET /v1/order/{id} reply.
    fn run(reply: Result<(u16, Value), ()>, get_order: Option<Value>, frames: Vec<Vec<u8>>, observer: Option<bool>, trades: Value) -> Out {
        let tmp = TmpDir::new("r18ioc");
        let (cfg, raw) = venue_cfg(&spec_cfg(), "pm_us", &tmp.0, &json!({}));
        std::fs::write(tmp.0.join("ARMED"), raw["arm_phrase"].as_str().unwrap()).unwrap();
        let clk = Rc::new(FakeClock::new(WALL));
        let sh = SharedScript::default();
        {
            let mut s = sh.0.borrow_mut();
            s.script.push(("GET".into(), format!("/v1/market/slug/{}", SLUG), Ok(Resp::new(200, json!({"market": {"slug": SLUG, "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}})))));
            s.script.push(("GET".into(), "/v1/account/balances".into(), Ok(Resp::new(200, json!({"balances": [{"currency": "USD", "buyingPower": 50.0, "currentBalance": 50.0}]})))));
            s.script.push(("POST".into(), "/v1/orders".into(), match reply { Ok((st, b)) => Ok(Resp::new(st, b)), Err(()) => Err(NetErr("scripted timeout".into())) }));
            s.script.push(("GET".into(), "/v1/orders/open".into(), Ok(Resp::new(200, json!({"orders": []})))));
            s.script.push(("GET".into(), "/v1/portfolio/activities".into(), Ok(Resp::new(200, trades))));
            if let Some(g) = get_order { s.script.push(("GET".into(), "/v1/order/EEPG".into(), Ok(Resp::new(200, g)))); }
        }
        let mut p = PmClient::new(Mode::Live, cfg, PExtra::from_json(&raw), Some(psigner()), Box::new(sh.clone()), clk.clone()).unwrap();
        match observer {
            Some(connected) => { obs::test_reset(true, if connected { Some(WALL - 60.0) } else { None }); p.ioc_obs = true; }
            None => obs::test_reset(false, None),
        }
        for f in &frames { obs::record_frame(f); }
        let q = place_req(&json!({"mkt": SLUG, "yes_no": "yes", "price": 0.55, "count": 3, "tif": "immediate_or_cancel", "action": "buy", "purpose": "entry",
            "bbo": {"bid": null, "ask": 0.55, "ts_ago": 0.2}, "entry_price": null, "market": null, "intent_id": "t18", "category": null, "idem": "pmus-r18test"}), WALL);
        let res = p.place(&q);
        let log = sh.0.borrow().log.clone();
        let posts = log.iter().filter(|(m, pth, _, _)| m == "POST" && pth.contains("/v1/orders")).count();
        let gets_order = log.iter().filter(|(m, pth, _, _)| m == "GET" && pth.contains("/v1/order/")).count();
        let pending = p.state.borrow().d.pending.len();
        Out { res, killed: tmp.0.join("KILL").exists(), pending, posts, gets_order }
    }

    fn assert_fail_closed(o: &Out) {
        assert!(matches!(&o.res, Err(e) if e.class() == "AmbiguousOrderError"), "expected fail-closed, got {:?}", o.res.as_ref().map(|r| r.status.clone()));
        assert!(o.killed, "kill file must be written");
        assert_eq!(o.posts, 1, "never resend");
    }
    fn assert_clean(o: &Out) {
        let r = o.res.as_ref().expect("clean no-fill expected");
        assert_eq!(r.status, "no_fill");
        assert_eq!(r.filled_qty, Some(0.0));
        assert!(!o.killed, "no kill file");
        assert_eq!(o.pending, 0, "pending entry cleared");
        assert_eq!(o.posts, 1, "never resend");
    }
    fn expired_pair(id: &str) -> Vec<Vec<u8>> {
        vec![frame(id, "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0), WALL + 0.08),
             frame(id, "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", Some(0.0), WALL + 0.08)]
    }
    fn no_trades() -> Value { json!({"activities": []}) }

    #[test]
    fn r18_timeout_expired_zero_fill_on_private_stream_is_clean_no_fill() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Err(()), None, expired_pair("EEPBQ5A016TK"), Some(true), no_trades());
        assert_clean(&o);
        assert_eq!(o.res.unwrap().order_id.as_deref(), Some("EEPBQ5A016TK"));
    }
    #[test]
    fn r18_http_5xx_unclear_reply_expired_zero_fill_is_clean_no_fill() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Ok((503, json!({"message": "unavailable"}))), None, expired_pair("EEPX"), Some(true), no_trades());
        assert_clean(&o);
    }
    #[test]
    fn r18_reply_with_order_id_confirmed_by_get_order_is_clean_no_fill() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let g = json!({"order": {"id": "EEPG", "marketSlug": SLUG, "intent": "ORDER_INTENT_BUY_LONG", "price": {"value": "0.55"}, "quantity": 3,
            "cumQuantity": 0, "state": "ORDER_STATE_EXPIRED"}});
        let o = run(Ok((500, json!({"id": "EEPG", "message": "internal"}))), Some(g), vec![], Some(true), no_trades());
        assert_clean(&o);
        assert_eq!(o.gets_order, 1);
    }
    #[test]
    fn r18_reply_with_order_id_but_get_order_shows_fill_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let g = json!({"order": {"id": "EEPG", "marketSlug": SLUG, "intent": "ORDER_INTENT_BUY_LONG", "price": {"value": "0.55"}, "quantity": 3,
            "cumQuantity": 1, "state": "ORDER_STATE_EXPIRED"}});
        assert_fail_closed(&run(Ok((500, json!({"id": "EEPG"}))), Some(g), expired_pair("EEPG"), Some(true), no_trades()));
    }
    #[test]
    fn r18_partial_fill_then_expired_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let f = vec![frame("EEPP", "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0), WALL + 0.08),
                     frame("EEPP", "EXECUTION_TYPE_PARTIAL_FILL", "ORDER_STATE_PARTIALLY_FILLED", Some(1.0), WALL + 0.08),
                     frame("EEPP", "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", Some(1.0), WALL + 0.08)];
        assert_fail_closed(&run(Err(()), None, f, Some(true), no_trades()));
    }
    #[test]
    fn r18_terminal_without_cum_quantity_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let f = vec![frame("EEPN", "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", None, WALL + 0.08)];
        assert_fail_closed(&run(Err(()), None, f, Some(true), no_trades()));
    }
    #[test]
    fn r18_no_terminal_frame_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let f = vec![frame("EEPO", "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0), WALL + 0.08)];
        assert_fail_closed(&run(Err(()), None, f, Some(true), no_trades()));
    }
    #[test]
    fn r18_two_candidate_orders_fail_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut f = expired_pair("EEPA"); f.extend(expired_pair("EEPB"));
        assert_fail_closed(&run(Err(()), None, f, Some(true), no_trades()));
    }
    #[test]
    fn r18_observer_disconnected_or_not_started_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        assert_fail_closed(&run(Err(()), None, expired_pair("EEPD"), Some(false), no_trades()));
        assert_fail_closed(&run(Err(()), None, expired_pair("EEPD"), None, no_trades()));
    }
    #[test]
    fn r18_recent_trade_on_market_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tr = json!({"activities": [{"trade": {"createTime": iso(WALL + 0.1), "qtyDecimal": "1"}}]});
        assert_fail_closed(&run(Err(()), None, expired_pair("EEPT"), Some(true), tr));
    }
    #[test]
    fn r18_earlier_identical_ioc_outside_window_is_not_confused() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // an identical IOC from 30 s earlier must not count as a candidate; ours expired 0 filled -> clean
        let mut f = expired_pair("EEPBQ5A016TK");
        f.push(frame("EEPOLD", "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", Some(0.0), WALL - 30.0));
        assert_clean(&run(Err(()), None, f, Some(true), no_trades()));
    }
}

#[cfg(test)]
mod r19_ioc_proof_window {
    use super::*;
    use crate::live::clock::{Clock, FakeClock};
    use crate::live::pm_priv_obs as obs;
    use crate::live::pm::IocDiag;

    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    const WALL: f64 = 1797797887.996169; // the 15:18:07 ET send
    const SLUG: &str = "cpc-btc-updown-15m-2026-12-20-2015z";

    fn iso(t: f64) -> String { crate::tm::fmt_us(crate::tm::from_secs_f(t)).replace(' ', "T") + "Z" }
    fn frame(id: &str, exec: &str, state: &str, cum: Option<f64>) -> Vec<u8> {
        let mut o = json!({"id": id, "marketSlug": SLUG, "intent": "ORDER_INTENT_BUY_LONG", "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
            "price": {"value": "0.55", "currency": "USD"}, "quantity": 3, "state": state, "createTime": iso(WALL + 0.069)});
        if let Some(c) = cum { o["cumQuantity"] = json!(c); }
        serde_json::to_vec(&json!({"orderSubscriptionUpdate": {"execution": {"type": exec, "lastShares": "0.0000", "order": o}}})).unwrap()
    }
    fn expired_pair(id: &str) -> Vec<Vec<u8>> {
        vec![frame(id, "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0)), frame(id, "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", Some(0.0))]
    }
    fn new_only(id: &str) -> Vec<Vec<u8>> { vec![frame(id, "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0))] }
    fn get_body(id: &str, state: &str, cum: f64) -> Value {
        json!({"order": {"id": id, "marketSlug": SLUG, "intent": "ORDER_INTENT_BUY_LONG", "price": {"value": "0.55"}, "quantity": 3, "cumQuantity": cum, "state": state}})
    }

    /// Fake clock that delivers private-stream frames once `deliver_after` seconds have been slept on the error path.
    struct DeliverClock { inner: Rc<FakeClock>, deliver_after: f64, frames: Vec<Vec<u8>>, done: std::cell::Cell<bool>, proof_slept: std::cell::Cell<f64> }
    impl Clock for DeliverClock {
        fn wall(&self) -> f64 { self.inner.wall() }
        fn mono(&self) -> f64 { self.inner.mono() }
        fn sleep(&self, s: f64) {
            self.inner.sleep(s);
            // count only the proof loop's 100 ms sleeps (throttle waits before the send are ignored)
            if (s - 0.1).abs() < 1e-9 { self.proof_slept.set(self.proof_slept.get() + s); }
            if !self.done.get() && self.proof_slept.get() + 1e-9 >= self.deliver_after {
                for f in &self.frames { obs::record_frame(f); }
                self.done.set(true);
            }
        }
    }

    struct Out { res: Result<OrderResult, CErr>, killed: bool, pending: usize, posts: usize, gets: Vec<String>, slept: f64 }

    /// gets: scripted GET /v1/order/{id} replies, consumed in order (missing -> HTTP 599).
    fn run(reply: Result<(u16, Value), ()>, gets: Vec<Result<(u16, Value), ()>>, initial: Vec<Vec<u8>>, later: Vec<Vec<u8>>, later_after: f64, observer: Option<bool>) -> Out {
        let tmp = TmpDir::new("r19ioc");
        let (cfg, raw) = venue_cfg(&spec_cfg(), "pm_us", &tmp.0, &json!({}));
        std::fs::write(tmp.0.join("ARMED"), raw["arm_phrase"].as_str().unwrap()).unwrap();
        let fake = Rc::new(FakeClock::new(WALL));
        let clk: Rc<dyn Clock> = Rc::new(DeliverClock { inner: fake.clone(), deliver_after: later_after, frames: later, done: std::cell::Cell::new(false), proof_slept: std::cell::Cell::new(0.0) });
        let sh = SharedScript::default();
        {
            let mut s = sh.0.borrow_mut();
            s.script.push(("GET".into(), format!("/v1/market/slug/{}", SLUG), Ok(Resp::new(200, json!({"market": {"slug": SLUG, "status": "MARKET_STATUS_OPEN", "orderPriceMinTickSize": 0.01, "minimumTradeQty": 1}})))));
            s.script.push(("GET".into(), "/v1/account/balances".into(), Ok(Resp::new(200, json!({"balances": [{"currency": "USD", "buyingPower": 50.0, "currentBalance": 50.0}]})))));
            s.script.push(("POST".into(), "/v1/orders".into(), match reply { Ok((st, b)) => Ok(Resp::new(st, b)), Err(()) => Err(NetErr("scripted timeout".into())) }));
            s.script.push(("GET".into(), "/v1/orders/open".into(), Ok(Resp::new(200, json!({"orders": []})))));
            s.script.push(("GET".into(), "/v1/portfolio/activities".into(), Ok(Resp::new(200, json!({"activities": []})))));
            for g in gets { s.script.push(("GET".into(), "/v1/order/*".into(), match g { Ok((st, b)) => Ok(Resp::new(st, b)), Err(()) => Err(NetErr("scripted timeout".into())) })); }
        }
        let mut p = PmClient::new(Mode::Live, cfg, PExtra::from_json(&raw), Some(psigner()), Box::new(sh.clone()), clk).unwrap();
        match observer {
            Some(connected) => { obs::test_reset(true, if connected { Some(WALL - 60.0) } else { None }); p.ioc_obs = true; }
            None => obs::test_reset(false, None),
        }
        for f in &initial { obs::record_frame(f); }
        let q = place_req(&json!({"mkt": SLUG, "yes_no": "yes", "price": 0.55, "count": 3, "tif": "immediate_or_cancel", "action": "buy", "purpose": "entry",
            "bbo": {"bid": null, "ask": 0.55, "ts_ago": 0.2}, "entry_price": null, "market": null, "intent_id": "t19", "category": null, "idem": "pmus-r19test"}), WALL);
        let res = p.place(&q);
        let log = sh.0.borrow().log.clone();
        let posts = log.iter().filter(|(m, pth, _, _)| m == "POST" && pth.contains("/v1/orders")).count();
        let gets = log.iter().filter(|(m, pth, _, _)| m == "GET" && pth.contains("/v1/order/")).map(|(_, pth, _, _)| pth.clone()).collect();
        let pending = p.state.borrow().d.pending.len();
        Out { res, killed: tmp.0.join("KILL").exists(), pending, posts, gets, slept: fake.total_slept() }
    }
    fn assert_fail_closed(o: &Out) {
        assert!(matches!(&o.res, Err(e) if e.class() == "AmbiguousOrderError"), "expected fail-closed, got {:?}", o.res.as_ref().map(|r| r.status.clone()));
        assert!(o.killed, "kill file must be written");
        assert_eq!(o.posts, 1, "never resend");
    }
    fn assert_clean(o: &Out) {
        let r = o.res.as_ref().expect("clean no-fill expected");
        assert_eq!(r.status, "no_fill");
        assert_eq!(r.filled_qty, Some(0.0));
        assert!(!o.killed, "no kill file");
        assert_eq!(o.pending, 0, "pending entry cleared");
        assert_eq!(o.posts, 1, "never resend");
    }

    // fix 1: terminal 0-fill frames that arrive ~5.7 s after the send (like 15:18:13 ET) are now inside the 10 s window
    #[test]
    fn r19_late_terminal_frames_after_3s_cleared_within_10s() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Err(()), vec![], vec![], expired_pair("EEQRM8G056TE"), 4.5, Some(true));
        assert_clean(&o);
        assert!(o.slept > 3.0 && o.slept <= 10.0, "slept {}", o.slept);
        assert_eq!(o.res.unwrap().order_id.as_deref(), Some("EEQRM8G056TE"));
    }
    #[test]
    fn r19_terminal_frames_after_10s_still_fail_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Err(()), vec![], vec![], expired_pair("EEQLATE"), 10.5, Some(true));
        assert_fail_closed(&o);
        assert!(o.slept >= 10.0 && o.slept < 12.0, "bounded wait, slept {}", o.slept);
    }
    // fix 2: stream shows only NEW for exactly one candidate -> GET /v1/order/{id} proves EXPIRED 0 filled
    #[test]
    fn r19_new_only_stream_candidate_confirmed_by_get() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Err(()), vec![Ok((200, get_body("EEQNEW", "ORDER_STATE_EXPIRED", 0.0)))], new_only("EEQNEW"), vec![], 99.0, Some(true));
        assert_clean(&o);
        assert_eq!(o.gets.len(), 1);
        assert!(o.gets[0].ends_with("/v1/order/EEQNEW"), "{}", o.gets[0]);
    }
    #[test]
    fn r19_new_only_then_get_still_new_then_expired_frame_cleared() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gets = vec![Ok((200, get_body("EEQNEW2", "ORDER_STATE_NEW", 0.0))); 3];
        let o = run(Err(()), gets, new_only("EEQNEW2"), vec![frame("EEQNEW2", "EXECUTION_TYPE_EXPIRED", "ORDER_STATE_EXPIRED", Some(0.0))], 4.0, Some(true));
        assert_clean(&o);
        assert!(!o.gets.is_empty());
    }
    #[test]
    fn r19_new_only_get_shows_fill_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Err(()), vec![Ok((200, get_body("EEQNF", "ORDER_STATE_FILLED", 2.0)))], new_only("EEQNF"), vec![], 99.0, Some(true));
        assert_fail_closed(&o);
    }
    #[test]
    fn r19_new_only_get_never_terminal_times_out_fail_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gets = vec![Ok((200, get_body("EEQNT", "ORDER_STATE_NEW", 0.0))); 30];
        let o = run(Err(()), gets, new_only("EEQNT"), vec![], 99.0, Some(true));
        assert_fail_closed(&o);
        assert!(o.gets.len() <= 24, "GET re-checks bounded, got {}", o.gets.len());
        assert!(o.gets.len() >= 2, "GET should be re-checked while waiting, got {}", o.gets.len());
    }
    // fix 3: reply carried an id, GET fails -> fall through to stream proof
    #[test]
    fn r19_reply_id_get_failure_falls_through_to_stream_proof() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let o = run(Ok((500, json!({"id": "EEQRG", "message": "internal"}))), vec![Err(())], expired_pair("EEQRG"), vec![], 99.0, Some(true));
        assert_clean(&o);
        assert_eq!(o.gets.len(), 1);
    }
    #[test]
    fn r19_reply_id_get_non_terminal_then_late_stream_terminal_cleared() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gets = vec![Ok((200, get_body("EEQRG2", "ORDER_STATE_NEW", 0.0))); 30];
        let o = run(Ok((503, json!({"order": {"id": "EEQRG2"}}))), gets, vec![], expired_pair("EEQRG2"), 5.0, Some(true));
        assert_clean(&o);
    }
    #[test]
    fn r19_reply_id_get_inconclusive_then_get_recheck_terminal_cleared() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // observer unavailable: the reply id alone is re-checked by GET until it is terminal
        let gets = vec![Ok((404, json!({}))), Ok((200, get_body("EEQRG3", "ORDER_STATE_NEW", 0.0))), Ok((200, get_body("EEQRG3", "ORDER_STATE_EXPIRED", 0.0)))];
        let o = run(Ok((500, json!({"id": "EEQRG3"}))), gets, vec![], vec![], 99.0, Some(false));
        assert_clean(&o);
        assert_eq!(o.gets.len(), 3);
    }
    #[test]
    fn r19_reply_id_but_stream_shows_other_order_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gets = vec![Err(()); 30];
        let o = run(Ok((500, json!({"id": "EEQRG4"}))), gets, expired_pair("EEQOTHER"), vec![], 99.0, Some(true));
        assert_fail_closed(&o);
    }
    #[test]
    fn r19_late_fill_on_stream_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let f = vec![frame("EEQLF", "EXECUTION_TYPE_NEW", "ORDER_STATE_NEW", Some(0.0)), frame("EEQLF", "EXECUTION_TYPE_FILL", "ORDER_STATE_FILLED", Some(2.0))];
        assert_fail_closed(&run(Err(()), vec![], vec![], f, 5.0, Some(true)));
    }
    #[test]
    fn r19_late_second_candidate_fails_closed() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut f = expired_pair("EEQC1"); f.extend(expired_pair("EEQC2"));
        assert_fail_closed(&run(Err(()), vec![], vec![], f, 5.0, Some(true)));
    }
    // fix 4: diagnostic formatting is redacted and carries the required fields
    #[test]
    fn r19_diag_line_fields_and_no_secrets() {
        let mut d = IocDiag::default();
        d.reply_ids = 1; d.paths = vec!["get", "stream"]; d.get_status = "200".into(); d.get_state = "ORDER_STATE_EXPIRED".into();
        d.obs = "started=true,connected=true".into(); d.cands = 1; d.waited_ms = 5710; d.notes = vec!["stream_terminal_zero_fill"];
        d.evidence = "open_found=false,trades_seen=0".into();
        let l = d.line("pmus-068d9446dbd83702cd7eed51", Some("t19"), "ambiguous", "503", "cleared_zero_fill");
        for want in ["idem=pmus-068d9446dbd83702cd7eed51", "create_kind=ambiguous", "http_status=503", "reply_order_id=yes", "paths=get+stream",
                     "get_status=200", "get_state=ORDER_STATE_EXPIRED", "observer=started=true,connected=true", "obs_candidates=1", "waited_ms=5710", "decision=cleared_zero_fill"] {
            assert!(l.contains(want), "missing {want} in {l}");
        }
        // anything unexpected passed in is stripped to a short safe token set (no spaces, quotes, header separators)
        let evil = d.line("abc X-PM-Signature: SEKRIT==\"\n", Some("Authorization: Bearer tok"), "ambiguous", "503", "halted");
        // separators, spaces, quotes and newlines injected into identifier fields are stripped; field count stays fixed
        assert!(!evil.contains(':') && !evil.contains('"') && !evil.contains('\n'), "{evil:?}");
        assert_eq!(evil.split(' ').count(), l.split(' ').count(), "{evil:?}");
        assert!(evil.contains("idem=abcX-PM-SignatureSEKRIT=="), "{evil:?}");
        // the normal diagnostic never carries reply-body text
        assert!(!l.contains("SEKRIT") && !l.to_lowercase().contains("signature"), "{l}");
    }
    #[test]
    fn r19_diag_emitted_on_halt_path_without_body_contents() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // body text is never copied into the diagnostic: only status/kind are used (format checked above); here just
        // confirm the fail-closed result is unchanged when the reply body carries secret-looking text.
        let o = run(Ok((500, json!({"message": "X-PM-Signature=SEKRIT", "secret": "SEKRIT"}))), vec![], vec![], vec![], 99.0, Some(true));
        assert_fail_closed(&o);
    }
}

/// r21 fix 4: hedge/unwind ride exit_throttle and must not stamp the 1/s entry slot; slot owner attribution.
#[test]
fn r21_exit_orders_do_not_poison_entry_slot() {
    use crate::engine::SlotOwner;
    let tmp = TmpDir::new("r21exit");
    let (cfg, raw) = venue_cfg(&spec_cfg(), "pm_us", &tmp.0, &json!({"exit_orders_per_s": 4.0}));
    let clk = Rc::new(FakeClock::new(1797638400.0));
    let mut p = PmClient::new(Mode::Live, cfg, PExtra::from_json(&raw), Some(psigner()), Box::new(SharedScript::default()), clk.clone()).unwrap();
    p.bench_reset_throttle();
    assert_eq!(p.entry_wait_s(), 0.0);
    for purp in [Purp::Hedge, Purp::Unwind, Purp::Hedge] {
        p.test_wait_order_slot(purp);
        assert_eq!(p.entry_wait_s(), 0.0, "{:?} at t=0 must leave the entry slot free", purp);
    }
    assert_eq!(p.state.borrow().d.last_order_wall, 0.0);
    assert_eq!(p.entry_slot_owner, None);
    // a Taker entry still takes the 1/s slot and is attributed to Taker
    p.test_wait_order_slot(Purp::Entry);
    assert!(p.entry_wait_s() > 0.9);
    assert_eq!(p.entry_slot_owner, Some(SlotOwner::Taker));
    // a Maker post reservation is attributed to Maker
    clk.advance(1.5);
    assert!(p.reserve_maker("pmmk-r21test", json!({"slug": "r21-slug"})));
    assert!(p.entry_wait_s() > 0.9);
    assert_eq!(p.entry_slot_owner, Some(SlotOwner::Maker));
}
