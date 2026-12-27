//! Kalshi lifecycle discovery: logger-key parity, created -> match in the trading thread's Swap within seconds,
//! determined / settled / closed -> dropped, reopen kept, PM side only from the logger's catalog file.
use crate::lifecycle::*;
use crate::matcher::parse_matches;
use crate::tm;
use std::time::{Duration, Instant};

fn created(tk: &str, floor: &str, rules: &str, stype: &str) -> String {
    let ev = tk.rsplitn(2, '-').nth(1).unwrap();
    format!(r#"{{"type":"market_lifecycle_v2","sid":13,"seq":3,"msg":{{"market_ticker":"{tk}","exchange_index":2,"open_ts":1,"close_ts":2,"event_type":"created",
      "additional_metadata":{{"event_ticker":"{ev}","strike_type":"{stype}","floor_strike":{floor},"rules_primary":"{rules}"}}}}}}"#)
}
const RULES: &str = "If the simple average of the sixty seconds of CF Benchmarks' Bitcoin Real-Time Index (BRTI) before 12 AM ET is above 49599.99, then the market resolves to Yes.";
fn ev(tk: &str, et: &str, extra: &str) -> String { format!(r#"{{"type":"market_lifecycle_v2","sid":13,"seq":9,"msg":{{"market_ticker":"{tk}","event_type":"{et}"{extra}}}}}"#) }
fn ts(s: &str) -> tm::Ts { tm::parse_iso_utc(s).unwrap() }

#[test]
fn kalshi_key_matches_the_logger_on_every_real_crypto_match() {
    let root = env!("CARGO_MANIFEST_DIR");
    let d: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/realdata/stream-matches.json", root)).unwrap()).unwrap();
    let now = ts(d["generated_utc"].as_str().unwrap());
    let mut n = 0;
    for m in d["matches"].as_array().unwrap() {
        if m["kind"] != "ns" || m["category"] != "crypto" { continue; }
        let tk = m["legs"]["kalshi"][0]["tk"].as_str().unwrap();
        let floor = tk.rsplit("-T").next().unwrap();
        let raw = created(tk, floor, RULES, "greater");
        let Lc::Created(c) = parse(raw.as_bytes(), now) else { panic!("not created") };
        let (key, _, _) = kalshi_key(&c, now).unwrap_or_else(|| panic!("no key for {}", tk));
        assert_eq!(format!("ns|{}", key), m["id"].as_str().unwrap(), "{}", tk);
        n += 1;
    }
    assert!(n >= 150, "only {} crypto matches checked", n);
    // the hourly example: Kalshi above 49599.99 at 12 AM ET Dec 15 == PM at-or-above 49600 at 05:00Z
    let raw = created("KXBTCD-26DEC1500-T49599.99", "49599.99", RULES, "greater");
    let Lc::Created(c) = parse(raw.as_bytes(), ts("2026-12-15T04:00:00Z")) else { panic!() };
    assert_eq!(kalshi_key(&c, ts("2026-12-15T04:00:00Z")).unwrap().0, "btc|2026-12-15T05:00:00Z|ge|49600");
    // logger filters: wrong series, strike type, rules, or already settled -> no key
    for (t, st, r) in [("KXBTC-26DEC1500-B49600", "greater", RULES), ("KXBTCD-26DEC1500-T49599.99", "between", RULES), ("KXBTCD-26DEC1500-T49599.99", "greater", "Coinbase price")] {
        let Lc::Created(c) = parse(created(t, "49599.99", r, st).as_bytes(), 0) else { panic!() };
        assert!(kalshi_key(&c, ts("2026-12-15T04:00:00Z")).is_none(), "{} {} {}", t, st, r);
    }
    let Lc::Created(c) = parse(raw.as_bytes(), 0) else { panic!() };
    assert!(kalshi_key(&c, ts("2026-12-15T05:00:00Z")).is_none(), "settle time passed");
}

#[test]
fn drop_and_reopen_rules() {
    let now = ts("2026-12-15T04:00:00Z");
    assert_eq!(parse(ev("KX-A", "determined", "").as_bytes(), now), Lc::Drop("KX-A".into(), "determined"));
    assert_eq!(parse(ev("KX-A", "settled", "").as_bytes(), now), Lc::Drop("KX-A".into(), "settled"));
    let soon = format!(r#","close_ts":{}"#, now / 1_000_000 + 30);
    let later = format!(r#","close_ts":{}"#, now / 1_000_000 + 3600);
    assert_eq!(parse(ev("KX-A", "close_date_updated", &soon).as_bytes(), now), Lc::Drop("KX-A".into(), "closed"));
    assert_eq!(parse(ev("KX-A", "close_date_updated", &later).as_bytes(), now), Lc::Reopen("KX-A".into()), "close moved into the future = re-open");
    assert_eq!(parse(ev("KX-A", "deactivated", "").as_bytes(), now), Lc::Other);
    assert_eq!(parse(br#"{"type":"orderbook_delta","msg":{}}"#, now), Lc::Other);
}

fn pm_cat_doc(items: &[(&str, &str, &str)]) -> String {
    let its: Vec<String> = items.iter().map(|(key, slug, end)| format!(r#"{{"slug":"{slug}","key":"{key}","cat":"crypto","fam":"crypto_above","label":"BTC >= 49600","glabel":"BTC price at 2026-12-15 00:00:00 ET (above-threshold contracts)","end":"{end}"}}"#)).collect();
    format!(r#"{{"t":"x","ttl":15,"items":[{}]}}"#, its.join(","))
}

#[test]
fn state_union_pairs_with_pm_catalog_and_drops() {
    let now = ts("2026-12-15T04:00:00Z");
    let key = "btc|2026-12-15T05:00:00Z|ge|49600";
    let mut st = DiscState::default();
    st.pm_cat = parse_pm_catalog(&serde_json::from_str(&pm_cat_doc(&[(key, "cpc-btc-above-hr-2026-12-15-0500z-49600", "2026-12-15T05:00:00Z")])).unwrap());
    // a file match on another key keeps flowing
    let fdoc: serde_json::Value = serde_json::from_str(r#"{"matches":[{"id":"ns|btc|2026-12-15T05:00:00Z|ge|50000","kind":"ns","category":"crypto","event":"e","start_utc":"2026-12-15T05:00:00Z",
      "legs":{"kalshi":[{"venue":"kalshi","disp":"Y","tk":"KXBTCD-26DEC1500-T49999.99","yes":true},{"venue":"kalshi","disp":"N","tk":"KXBTCD-26DEC1500-T49999.99","yes":false}],
              "pm":[{"venue":"pm","disp":"Y","slug":"cpc-btc-above-hr-2026-12-15-0500z-50000","long":true},{"venue":"pm","disp":"N","slug":"cpc-btc-above-hr-2026-12-15-0500z-50000","long":false}]}}]}"#).unwrap();
    st.file.load(parse_matches(&fdoc), now);
    assert_eq!(st.live(now).len(), 1);
    assert!(st.on_frame(created("KXBTCD-26DEC1500-T49599.99", "49599.99", RULES, "greater").as_bytes(), now));
    let live = st.live(now);
    assert_eq!(live.len(), 2);
    let m = live.iter().find(|m| m.id == format!("ns|{}", key)).unwrap();
    assert_eq!(m.kind, "ns"); assert_eq!(m.start_utc, Some(ts("2026-12-15T05:00:00Z")));
    assert!(m.legs.iter().any(|(_, l)| l[0].slug.as_deref() == Some("cpc-btc-above-hr-2026-12-15-0500z-49600")));
    assert!(m.legs.iter().any(|(_, l)| l[0].tk.as_deref() == Some("KXBTCD-26DEC1500-T49599.99") && l[0].yes && !l[1].yes));
    assert_eq!(st.lc_only(&live), 1);
    // no PM counterpart in the logger's catalog -> no match (Kalshi alone is not tradable)
    assert!(st.on_frame(created("KXBTCD-26DEC1500-T48599.99", "48599.99", RULES, "greater").as_bytes(), now));
    assert_eq!(st.live(now).len(), 2);
    // within 2 min of settle the logger does not pair (nsPairs rule)
    assert_eq!(st.live(ts("2026-12-15T04:58:30Z")).len(), 1, "only the file match, which drops at start + 60 s");
    // drops: lifecycle determined drops the lifecycle match and a FILE match alike
    assert!(st.on_frame(ev("KXBTCD-26DEC1500-T49599.99", "determined", "").as_bytes(), now));
    assert!(st.on_frame(ev("KXBTCD-26DEC1500-T49999.99", "close_date_updated", &format!(r#","close_ts":{}"#, now / 1_000_000)).as_bytes(), now));
    assert_eq!(st.live(now).len(), 0);
    // a close moved into the future (re-open) brings the file match back
    assert!(st.on_frame(ev("KXBTCD-26DEC1500-T49999.99", "close_date_updated", &format!(r#","close_ts":{}"#, now / 1_000_000 + 3600)).as_bytes(), now));
    assert_eq!(st.live(now).len(), 1);
    // the file later carries the same key: no duplicate
    let mut st2 = DiscState::default();
    st2.pm_cat = st.pm_cat.clone();
    st2.on_frame(created("KXBTCD-26DEC1500-T49599.99", "49599.99", RULES, "greater").as_bytes(), now);
    let both: serde_json::Value = serde_json::from_str(&serde_json::json!({"matches": [{"id": format!("ns|{}", key), "kind": "ns", "category": "crypto", "event": "e", "start_utc": "2026-12-15T05:00:00Z",
        "legs": {"kalshi": [{"venue": "kalshi", "disp": "Y", "tk": "KXBTCD-26DEC1500-T49599.99", "yes": true}, {"venue": "kalshi", "disp": "N", "tk": "KXBTCD-26DEC1500-T49599.99", "yes": false}],
                 "pm": [{"venue": "pm", "disp": "Y", "slug": "cpc-btc-above-hr-2026-12-15-0500z-49600", "long": true}, {"venue": "pm", "disp": "N", "slug": "cpc-btc-above-hr-2026-12-15-0500z-49600", "long": false}]}}]}).to_string()).unwrap();
    st2.file.load(parse_matches(&both), now);
    assert_eq!(st2.live(now).len(), 1);
}

#[test]
fn created_reaches_the_trading_thread_within_seconds_and_determined_drops_it() {
    let dir = std::env::temp_dir().join(format!("pmr-lc-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("catalog")).unwrap();
    let mp = dir.join("stream-matches.json");
    std::fs::write(&mp, r#"{"matches":[]}"#).unwrap();
    // settle 3 h from now (real clock: the thread uses wall time)
    let settle = (tm::now_utc() / 3_600_000_000 + 3) * 3_600_000_000;
    let et = tm::utc_to_et(settle);
    let (y, mo, d, h, ..) = tm::parts(et);
    let mon = ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"][(mo - 1) as usize];
    let tk = format!("KXBTCD-{:02}{}{:02}{:02}-T49599.99", y % 100, mon, d, h);
    let iso = tm::fmt_s(settle).replace(' ', "T") + "Z";
    let key = format!("btc|{}|ge|49600", iso);
    std::fs::write(dir.join("catalog").join("pmns__crypto.json"), pm_cat_doc(&[(&key, "cpc-btc-new-hourly", &iso)])).unwrap();
    let (ftx, frx) = std::sync::mpsc::channel::<Vec<u8>>();
    let adopted = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let rx = spawn(DiscCfg { matches_path: mp.to_string_lossy().into(), catalog_path: catalog_path_for(&mp.to_string_lossy()), categories: vec!["crypto".into()],
        first_mtime: None, seed: vec![], source: LcSource::Chan(frx), held: Held::default(), adopted: adopted.clone(), pm: Default::default(), pm_shared: Default::default() }, |_| {});
    // first swap may or may not come (empty -> empty sends nothing); push the created frame and time it
    std::thread::sleep(Duration::from_millis(300));
    while rx.try_recv().is_ok() {}
    let t0 = Instant::now();
    ftx.send(created(&tk, "49599.99", RULES, "greater").into_bytes()).unwrap();
    let sw = rx.recv_timeout(Duration::from_secs(5)).expect("no swap within 5 s");
    let dt = t0.elapsed();
    assert!(dt < Duration::from_secs(2), "took {:?}", dt);
    assert_eq!(sw.live, 1); assert_eq!(sw.lc_only, 1);
    assert_eq!(sw.k_add, vec![tk.clone()]); assert!(sw.k_del.is_empty());
    assert_eq!(sw.pm_add, vec!["cpc-btc-new-hourly".to_string()]);
    assert_eq!(sw.remap, vec![u32::MAX]);
    // the PM side arrives prebuilt: open shard 0 and its subscription message, plus shard 0's reconnect list
    assert_eq!(sw.pm.cmds.first(), Some(&crate::discovery::PmCmd::Open(0)));
    assert!(sw.pm.cmds.iter().any(|c| matches!(c, crate::discovery::PmCmd::Send(0, m) if m.contains("cpc-btc-new-hourly"))));
    assert_eq!(sw.pm.connect.len(), 1); assert!(sw.pm.connect[0].1.iter().any(|m| m.contains("cpc-btc-new-hourly")));
    // the next swap waits until the trading thread has adopted this one
    ftx.send(ev(&tk, "determined", "").into_bytes()).unwrap();
    assert!(rx.recv_timeout(Duration::from_millis(800)).is_err(), "no second swap before the first is adopted");
    adopted.store(sw.gen, std::sync::atomic::Ordering::Release);
    assert!(sw.matcher.as_ref().unwrap().index.contains_key(&(crate::fees::Venue::Kalshi, tk.clone())));
    eprintln!("created -> swap in {:?}", dt);
    let sw = rx.recv_timeout(Duration::from_secs(5)).expect("no drop swap");
    assert_eq!(sw.live, 0); assert_eq!(sw.k_del, vec![tk.clone()]); assert_eq!(sw.pm_del, vec!["cpc-btc-new-hourly".to_string()]); assert!(sw.k_add.is_empty());
    assert!(sw.pm.cmds.iter().any(|c| matches!(c, crate::discovery::PmCmd::Send(0, m) if m.contains("unsubscribe"))), "{:?}", sw.pm.cmds);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn adopt_keeps_row_dedup_and_returns_the_old_matcher() {
    let d: serde_json::Value = serde_json::from_str(r#"{"matches":[{"id":"m1","kind":"ns","category":"crypto","event":"e","start_utc":"2026-12-15T05:00:00Z",
      "legs":{"kalshi":[{"venue":"kalshi","disp":"Y","tk":"KX-A","yes":true},{"venue":"kalshi","disp":"N","tk":"KX-A","yes":false}],
              "pm":[{"venue":"pm","disp":"Y","slug":"s-a","long":true},{"venue":"pm","disp":"N","slug":"s-a","long":false}]}}]}"#).unwrap();
    let cats = vec!["crypto".to_string()];
    let mut mt = crate::matcher::Matcher::new(parse_matches(&d), &cats);
    let mut k = crate::kbook::KFeed::new(10); k.want("KX-A"); k.on_connect();
    k.handle(br#"{"type":"orderbook_snapshot","seq":1,"msg":{"market_ticker":"KX-A","yes_dollars_fp":[["0.40","10"]],"no_dollars_fp":[["0.55","4"]],"sending_ts_ms":1}}"#, 2.0);
    let mut p = crate::pmbook::PmBooks::default();
    p.handle(br#"{"marketData":{"marketSlug":"s-a","bids":[{"px":{"value":"0.50"},"qty":"7"}],"offers":[{"px":{"value":"0.52"},"qty":"6"}]}}"#, 3.0);
    let mut strs = crate::row::Interner::default();
    let now = ts("2026-12-15T04:00:00Z");
    assert_eq!(mt.on_book(crate::fees::Venue::Pm, "s-a", tm::utc_to_et(now), now, &k, &p, &mut strs, None).len(), 1);
    let old = mt.adopt(crate::matcher::Matcher::new(parse_matches(&d), &cats));
    assert_eq!(old.matches.len(), 1);
    assert!(mt.on_book(crate::fees::Venue::Pm, "s-a", tm::utc_to_et(now), now, &k, &p, &mut strs, None).is_empty());
}


#[test]
fn derived_pm_slug_hits_every_historical_pair() {
    let root = env!("CARGO_MANIFEST_DIR");
    // 1) every traded crypto match: Kalshi ticker -> created frame -> key -> derived slug == the logger's PM slug
    let d: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/realdata/stream-matches.json", root)).unwrap()).unwrap();
    let now = ts(d["generated_utc"].as_str().unwrap());
    let (mut n, mut miss) = (0, vec![]);
    for m in d["matches"].as_array().unwrap() {
        if m["kind"] != "ns" || m["category"] != "crypto" { continue; }
        let tk = m["legs"]["kalshi"][0]["tk"].as_str().unwrap();
        let Lc::Created(c) = parse(created(tk, tk.rsplit("-T").next().unwrap(), RULES, "greater").as_bytes(), now) else { panic!() };
        let (key, settle, _) = kalshi_key(&c, now).unwrap();
        let want = m["legs"]["pm"][0]["slug"].as_str().unwrap();
        let got = derive_pm(&key, settle).unwrap();
        if got.slug != want { miss.push(format!("{} -> {} (want {})", tk, got.slug, want)); }
        assert_eq!(got.end, Some(settle));
        n += 1;
    }
    assert!(miss.is_empty(), "{} of {} missed: {:?}", miss.len(), n, &miss[..miss.len().min(10)]);
    assert!(n >= 150);
    // 2) every PM crypto listing in the logger catalog (incl. ones never matched): key -> slug, label, group label
    let cat: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/realdata/pmns__crypto.json", root)).unwrap()).unwrap();
    let (mut c, mut miss) = (0, vec![]);
    for it in cat["items"].as_array().unwrap() {
        if it["fam"] != "crypto_above" { continue; }
        let key = it["key"].as_str().unwrap();
        let settle = ts(key.split('|').nth(1).unwrap());
        let got = derive_pm(key, settle).unwrap();
        if got.slug != it["slug"] || got.label != it["label"] || got.glabel != it["glabel"] { miss.push(format!("{} -> {} / {} / {}", key, got.slug, got.label, got.glabel)); }
        c += 1;
    }
    assert!(miss.is_empty(), "{} of {} catalog items missed: {:?}", miss.len(), c, &miss[..miss.len().min(10)]);
    assert!(c >= 400, "only {} catalog items", c);
    // 3) the rule uses ET, so summer (EDT, 5 PM ET = 21:00Z) still maps right
    assert_eq!(derive_pm("btc|2027-07-16T21:00:00Z|ge|90000", ts("2027-07-16T21:00:00Z")).unwrap().slug, "cpc-btc-above-wk-2027-07-16-90000");
    assert_eq!(derive_pm("eth|2027-07-15T21:00:00Z|ge|3000.5", ts("2027-07-15T21:00:00Z")).unwrap().slug, "cpceth-eth-above-day-2027-07-15-3000p5");
    assert_eq!(derive_pm("sol|2027-07-15T22:00:00Z|ge|58", ts("2027-07-15T22:00:00Z")).unwrap().slug, "cpcsol-sol-above-hr-2027-07-15-2200z-58");
    assert!(derive_pm("doge|2027-07-15T22:00:00Z|ge|1", 0).is_none());
}

#[test]
fn derived_slug_pairs_a_new_kalshi_market_before_the_catalog_lists_it() {
    let now = ts("2026-12-15T04:00:00Z");
    let raw = created("KXBTCD-26DEC1500-T49599.99", "49599.99", RULES, "greater");
    let mut off = DiscState::default();
    off.on_frame(raw.as_bytes(), now);
    assert!(off.live(now).is_empty(), "without derivation the PM side must come from the catalog");
    let mut st = DiscState { derive_slugs: true, ..Default::default() };
    st.on_frame(raw.as_bytes(), now);
    let live = st.live(now);
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].id, "ns|btc|2026-12-15T05:00:00Z|ge|49600");
    let slugs: Vec<String> = live[0].legs.iter().flat_map(|(_, ls)| ls.iter().filter_map(|l| l.slug.clone())).collect();
    assert!(slugs.iter().all(|s| s == "cpc-btc-above-hr-2026-12-15-0500z-49600"), "{:?}", slugs);
    // determined -> gone, even though it was never in the catalog
    st.on_frame(ev("KXBTCD-26DEC1500-T49599.99", "determined", "").as_bytes(), now);
    assert!(st.live(now).is_empty());
}



#[test]
fn apply_all_queues_for_down_shards_but_still_ramps_one_at_a_time() {
    use crate::discovery::*;
    let g = PmGate { ramp_stopped: false, rejected: false };
    let want: Vec<String> = (0..1500).map(|i| format!("s{:05}", i)).collect();
    let mut a = PmPlanner::default();
    let c = a.apply_all(&want, &[], &[], g);
    assert_eq!(c.first(), Some(&PmCmd::Open(0)));
    assert_eq!(c.iter().filter(|x| matches!(x, PmCmd::Open(_))).count(), 1, "one connection per step");
    assert_eq!(c.iter().filter(|x| matches!(x, PmCmd::Send(0, _))).count(), 10, "messages queued for the not-yet-up shard");
    assert_eq!(a.overflow.len(), 500);
    // shard 0 still connecting: no second connection, nothing new
    assert!(a.apply_all(&[], &[], &[false], g).is_empty());
    let c = a.apply_all(&[], &[], &[true], g);
    assert_eq!(c.first(), Some(&PmCmd::Open(1)));
    let pb = a.prebuilt(c);
    assert_eq!(pb.connect.len(), 1); assert_eq!(pb.connect[0].0, 1); assert_eq!(pb.connect[0].1.len(), 5);
    assert_eq!(pb.overflow, 0); assert_eq!(pb.assigned, 1500);
    // a removal while shard 1 is down still produces its unsubscribe/resubscribe (drained on reconnect, snapshot has the result)
    let c = a.apply_all(&[], &["s01499".to_string()], &[true, false], g);
    assert!(c.iter().any(|x| matches!(x, PmCmd::Send(1, m) if m.contains("unsubscribe"))));
    let pb = a.prebuilt(c);
    assert!(pb.connect[0].1.iter().all(|m| !m.contains("s01499")));
    // a rejection gate parks new slugs
    let c = a.apply_all(&["new1".to_string()], &[], &[true, true], PmGate { ramp_stopped: true, rejected: true });
    assert!(c.is_empty()); assert!(a.overflow.contains("new1"));
}

#[test]
fn derive_pm_15m_matches_live_slugs() {
    let settle = ts("2026-12-18T23:30:00Z");
    assert_eq!(derive_pm_15m("btc", settle).unwrap().slug, "cpc-btc-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("eth", settle).unwrap().slug, "cpceth-eth-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("sol", settle).unwrap().slug, "cpcsol-sol-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("xrp", settle).unwrap().slug, "cpcxrp-xrp-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("bnb", settle).unwrap().slug, "cpcbnb-bnb-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("doge", settle).unwrap().slug, "cpcdoge-doge-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("hype", settle).unwrap().slug, "cpchype-hype-updown-15m-2026-12-18-2315z");
    assert_eq!(derive_pm_15m("zec", settle).unwrap().slug, "cpczec-zec-updown-15m-2026-12-18-2315z");
    assert!(derive_pm_15m("unknown", settle).is_none());
}

#[test]
fn seed_crypto_15m_builds_exact_tickers_and_respects_lead() {
    let now = ts("2026-12-18T23:16:00Z");
    let ms = seed_crypto_15m(now);
    assert_eq!(ms.len(), 8, "8 coins x active window only");
    let btc = ms.iter().find(|m| m.id == "ns|btc|2026-12-18T23:30:00Z|updown15m").expect("btc 23:30Z");
    let ktks: Vec<&str> = btc.legs.iter().flat_map(|(_, ls)| ls.iter().filter_map(|l| l.tk.as_deref())).collect();
    let slugs: Vec<&str> = btc.legs.iter().flat_map(|(_, ls)| ls.iter().filter_map(|l| l.slug.as_deref())).collect();
    assert!(ktks.iter().all(|t| *t == "KXBTC15M-26DEC181830-30"), "{:?}", ktks);
    assert!(slugs.iter().all(|s| *s == "cpc-btc-updown-15m-2026-12-18-2315z"), "{:?}", slugs);
    // Inside 2 min lead before 23:30Z: upcoming 23:45Z window is not yet open, so nothing is seeded
    let near = ts("2026-12-18T23:28:30Z");
    assert!(seed_crypto_15m(near).is_empty());
    // Just after 23:30Z rolls over: the 23:45Z window (8 coins) becomes active
    let next = ts("2026-12-18T23:30:01Z");
    let ms3 = seed_crypto_15m(next);
    assert_eq!(ms3.len(), 8);
    assert!(ms3.iter().all(|m| m.id.contains("2026-12-18T23:45:00Z")));
}

#[test]
fn disc_state_holds_back_future_15m_lifecycle_until_window_starts() {
    let now = ts("2026-12-18T23:16:00Z");
    let rules15 = "If the simple average of the sixty seconds of CF Benchmarks' BRTI before 6:45 PM EST on Dec 18, 2026 is at least the simple average of the sixty seconds of CF Benchmarks' BRTI before 6:30 PM EST on December 18, 2026, then the market resolves to Yes.";
    let raw = created("KXBTC15M-26DEC181845-45", "45684.62", rules15, "greater_or_equal");
    let mut st = DiscState { derive_slugs: true, crypto_15m: true, ..Default::default() };
    assert!(st.on_frame(raw.as_bytes(), now));
    assert!(st.k_new.contains_key("KXBTC15M-26DEC181845-45"));
    // Before 23:30Z: the 23:45Z window has not opened yet, so it must NOT appear in live()
    assert!(st.live(now).iter().all(|m| !m.id.contains("2026-12-18T23:45:00Z")));
    // At 23:30:00Z: now active, appears in live()
    let open = ts("2026-12-18T23:30:00Z");
    assert!(st.live(open).iter().any(|m| m.id == "ns|btc|2026-12-18T23:45:00Z|updown15m"));
}

#[test]
fn kalshi_key_15m_parses_valid_and_rejects_bad() {
    let now = ts("2026-12-18T23:16:00Z");
    let rules15 = "If the simple average of the sixty seconds of CF Benchmarks' BRTI before 6:30 PM EST on Dec 18, 2026 is at least the simple average of the sixty seconds of CF Benchmarks' BRTI before 6:15 PM EST on December 18, 2026, then the market resolves to Yes.";
    let ok = KCreated { ticker: "KXBTC15M-26DEC181830-30".into(), event_ticker: "KXBTC15M-26DEC181830".into(), strike_type: "greater_or_equal".into(), floor_strike: Some(45684.62), rules_primary: rules15.into() };
    let (k, settle, lab) = kalshi_key_15m(&ok, now).expect("should parse KXBTC15M");
    assert_eq!(k, "btc|2026-12-18T23:30:00Z|updown15m");
    assert_eq!(settle, ts("2026-12-18T23:30:00Z"));
    assert_eq!(lab, "BTC Up 15m");
    let bad_rule = KCreated { rules_primary: "Some other index".into(), ..ok.clone() };
    assert!(kalshi_key_15m(&bad_rule, now).is_none());
    let bad_ser = KCreated { event_ticker: "KXBTCD-26DEC181830".into(), ..ok.clone() };
    assert!(kalshi_key_15m(&bad_ser, now).is_none());
    let far = KCreated { event_ticker: "KXBTC15M-26DEC192300".into(), ..ok };
    assert!(kalshi_key_15m(&far, now).is_none(), "beyond 3h horizon should be skipped");
}

#[test]
fn disc_state_crypto_15m_off_by_default_and_rolls_when_on() {
    let now = ts("2026-12-18T23:16:00Z");
    let mut off = DiscState::default();
    assert!(off.live(now).is_empty(), "crypto_15m must be off by default");
    let mut on = DiscState { crypto_15m: true, derive_slugs: true, ..Default::default() };
    let l1 = on.live(now);
    assert_eq!(l1.len(), 8);
    assert!(l1.iter().all(|m| m.id.contains("2026-12-18T23:30:00Z")));
    // Advance past 23:30Z -> old window dropped, 23:45Z window rolled in
    let l2 = on.live(ts("2026-12-18T23:31:00Z"));
    assert_eq!(l2.len(), 8);
    assert!(l2.iter().all(|m| m.id.contains("2026-12-18T23:45:00Z")));
    assert!(l2.iter().all(|m| !m.id.contains("2026-12-18T23:30:00Z")));
}

#[test]
fn v11_file_must_respect_scope() {
    let now = ts("2026-12-19T06:00:01Z");
    let mut state = DiscState {crypto_15m:true, ..Default::default()};
    let good = seed_crypto_15m(now).into_iter().find(|m|m.id.starts_with("ns|btc|")).unwrap();
    assert!(in_crypto_15m_scope(&good));
    let mut wrong = good.clone();
    wrong.id = "ns|btc|2026-12-19T07:00:00Z|ge|49600".into();
    for (_,legs) in &mut wrong.legs {
        for leg in legs {
            if leg.tk.is_some() {leg.tk=Some("KXBTCD-26DEC1902-T49599.99".into());}
            if leg.slug.is_some() {leg.slug=Some("cpc-btc-above-hr-2026-12-19-0700z-49600".into());}
        }
    }
    let mut disguised=wrong.clone();
    disguised.id=good.id.clone();
    assert!(!in_crypto_15m_scope(&disguised));
    state.file.load(vec![wrong.clone(),good.clone()],now);
    let live=state.live(now);
    assert!(live.iter().any(|m|m.id==good.id));
    assert!(!live.iter().any(|m|m.id==wrong.id),"hourly file match escaped");
}

#[test]
fn seed_crypto_15m_prewarm_eliminates_rollover_blackout() {
    // 90s before 23:30Z rollover with 120s prewarm: both 23:30Z (expiring) and 23:45Z (upcoming) are present
    let near = ts("2026-12-18T23:28:30Z");
    let ms = seed_crypto_15m_with_prewarm(near, 120);
    assert!(ms.iter().any(|m| m.id.contains("2026-12-18T23:30:00Z")), "expiring window must remain subscribed");
    assert!(ms.iter().any(|m| m.id.contains("2026-12-18T23:45:00Z")), "upcoming window must pre-warm before rollover");
    // Earlier in window (14 min before 23:30Z): only 23:30Z is present
    let mid = ts("2026-12-18T23:16:00Z");
    let ms_mid = seed_crypto_15m_with_prewarm(mid, 120);
    assert!(ms_mid.iter().all(|m| m.id.contains("2026-12-18T23:30:00Z")));
    // DiscState with prewarm enabled surfaces upcoming window during the rollover lead
    let mut st = DiscState { crypto_15m: true, derive_slugs: true, crypto_15m_prewarm_s: 120, ..Default::default() };
    let live = st.live(near);
    assert!(live.iter().any(|m| m.id.contains("2026-12-18T23:30:00Z")));
    assert!(live.iter().any(|m| m.id.contains("2026-12-18T23:45:00Z")));
}
