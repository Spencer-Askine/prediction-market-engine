#[allow(dead_code)]
#[path="../src/bin/maker_shadow.rs"]
mod shadow;
use shadow::{MarketEvent::*,simulate,SimConfig};

#[test]
fn kalshi_cap_also_applies() {
    let events = [KalshiBook{t_ms:0,asks:vec![(0.80,3.0)]},
        TradePrint{t_ms:10,px:0.15,qty:3.0},CancelReq{t_ms:300}];
    let cfg=SimConfig::default();
    for r in simulate(&events,&cfg,0.15,3.0,0.0) {
        assert!(r.total_hedged_qty*0.80<=cfg.leg_cap_usd,"{r:?}");
    }
}

#[test]
fn no_bid_before_first_kalshi_book() {
    let p=std::env::temp_dir().join(format!("review-{}-future.jsonl",std::process::id()));
    let events=[TradePrint{t_ms:10,px:0.40,qty:5.0},
        KalshiBook{t_ms:20,asks:vec![(0.45,5.0)]},CancelReq{t_ms:300}];
    std::fs::write(&p,events.iter().map(|x|serde_json::to_string(x).unwrap()).collect::<Vec<_>>().join("\n")).unwrap();
    let out=std::process::Command::new(env!("CARGO_BIN_EXE_pmr-maker-shadow")).arg("--replay").arg(&p).output().unwrap();
    std::fs::remove_file(p).unwrap();
    assert!(out.status.success());
    let rows:Vec<serde_json::Value>=serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.len(),4);
    for r in rows { assert_eq!(r["fills"],0,"{r}"); }
}
