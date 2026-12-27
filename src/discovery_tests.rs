//! Mid-run discovery tests: new market -> matched -> tradable; expired -> dropped; WS limits and ramp respected.
use crate::discovery::*;
use crate::fees::Venue;
use crate::kbook::KFeed;
use crate::matcher::{parse_matches, Matcher};
use crate::pmbook::PmBooks;
use crate::tm;
use std::collections::BTreeSet;

fn mjson(id: &str, tk: &str, slug: &str, start: &str) -> String {
    format!(r#"{{"id":"{id}","kind":"ns","category":"crypto","event":"BTC {id}","start_utc":"{start}",
      "legs":{{"kalshi":[{{"venue":"kalshi","disp":"Yes","tk":"{tk}","yes":true}},{{"venue":"kalshi","disp":"No","tk":"{tk}","yes":false}}],
              "pm":[{{"venue":"pm","disp":"Yes","slug":"{slug}","long":true}},{{"venue":"pm","disp":"No","slug":"{slug}","long":false}}]}}}}"#)
}
fn doc(ms: &[String]) -> String { format!(r#"{{"matches":[{}]}}"#, ms.join(",")) }
fn cats() -> Vec<String> { vec!["crypto".into()] }
fn ts(s: &str) -> tm::Ts { tm::parse_iso_utc(s).unwrap() }
fn set(v: Vec<String>) -> BTreeSet<String> { v.into_iter().collect() }
fn slugs(n: usize, p: &str) -> BTreeSet<String> { (0..n).map(|i| format!("{}{:05}", p, i)).collect() }

#[test]
fn new_market_mid_run_is_matched_subscribed_and_tradable() {
    let dir = std::env::temp_dir().join(format!("pmr-disc-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("stream-matches.json");
    let p = path.to_str().unwrap().to_string();
    let a = mjson("m-9pm", "KXBTCD-26DEC1421-T100000", "btc-9pm", "2026-12-15T02:00:00Z");
    std::fs::write(&path, doc(&[a.clone()])).unwrap();
    let mut last = None;
    let first = poll_once(&p, &mut last).expect("first load");
    assert!(poll_once(&p, &mut last).is_none(), "unchanged mtime -> nothing");
    let now = ts("2026-12-15T01:00:00Z");
    let mut u = Universe::default(); u.load(first.matches, now);
    let mut mt = Matcher::new(u.live(now), &cats());
    let mut k = KFeed::new(300); let mut tks = mt.kalshi_tickers(); tks.sort(); k.sync_to(&tks); k.on_connect();
    let mut id = 0u64;
    assert_eq!(k.take_cmds(&mut id).len(), 1, "first subscribe");
    k.handle(br#"{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":7}}"#, 1.0);

    // the logger's builder adds the new hourly market: a half-written file is skipped, the full one is picked up
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(&path, "{\"matches\":[").unwrap();
    let _ = std::fs::File::options().write(true).open(&path).unwrap().set_modified(std::time::SystemTime::now());
    assert!(poll_once(&p, &mut last).is_none(), "partial JSON is not consumed");
    let b = mjson("m-10pm", "KXBTCD-26DEC1422-T100000", "btc-10pm", "2026-12-15T03:00:00Z");
    std::fs::write(&path, doc(&[a, b])).unwrap();
    let _ = std::fs::File::options().write(true).open(&path).unwrap().set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(1));
    let l = poll_once(&p, &mut last).expect("reload after the builder rewrote the file");
    u.load(l.matches, now);
    mt.replace(u.live(now), &cats());
    let mut tks = mt.kalshi_tickers(); tks.sort();
    assert_eq!(k.sync_to(&tks), (1, 0, 0));
    let cmds = k.take_cmds(&mut id);
    assert_eq!(cmds.len(), 1);
    assert!(cmds[0].contains("add_markets") && cmds[0].contains("KXBTCD-26DEC1422-T100000") && cmds[0].contains("\"sids\":[7]"), "{}", cmds[0]);
    let mut pl = PmPlanner::default();
    let gate = PmGate { ramp_stopped: false, rejected: false };
    assert_eq!(pl.replan(&set(vec!["btc-9pm".into()]), &[], gate), vec![PmCmd::Open(0)]);
    let c = pl.replan(&set(mt.pm_slugs()), &[true], gate);
    assert!(c.iter().any(|x| matches!(x, PmCmd::Send(0, m) if m.contains("btc-10pm") && m.contains("subscribe"))), "{:?}", c);

    // books arrive for the new market -> a row -> the paper engine starts an attempt on it
    k.handle(br#"{"type":"orderbook_snapshot","sid":7,"seq":1,"msg":{"market_ticker":"KXBTCD-26DEC1422-T100000","yes_dollars_fp":[["0.40","50"]],"no_dollars_fp":[["0.55","50"]],"sending_ts_ms":1}}"#, 2.0);
    let mut pb = PmBooks::default();
    pb.handle(br#"{"marketData":{"marketSlug":"btc-10pm","bids":[{"px":{"value":"0.50"},"qty":"50"}],"offers":[{"px":{"value":"0.52"},"qty":"50"}]}}"#, 3.0);
    let root = env!("CARGO_MANIFEST_DIR");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{}/spec-py-snapshot/config.json", root)).unwrap()).unwrap();
    for (kk, vv) in [("kfeed_gate", false), ("kalshi_real_fill", false), ("book_fill", false), ("notify_enabled", false)] { v[kk] = vv.into(); }
    let cfg = crate::config::FullCfg::from_json(&v.to_string()).unwrap();
    let mut eng = crate::engine::Engine::new(cfg.engine.clone());
    let mut started = false;
    for s in 0..20 {
        let t = now + s * 500_000;
        let rows = mt.on_book(Venue::Pm, "btc-10pm", tm::utc_to_et(t), t, &k, &pb, &mut eng.strs, None);
        if s == 0 { assert_eq!(rows.len(), 1, "new market produces a row"); assert_eq!(eng.strs.s(rows[0].m), "m-10pm"); }
        // re-emit the same quote each step so the engine sees a steady book (as a live feed would on any update)
        let rows = if rows.is_empty() { mt.last_sig.iter_mut().for_each(|x| *x = None); mt.on_book(Venue::Pm, "btc-10pm", tm::utc_to_et(t), t, &k, &pb, &mut eng.strs, None) } else { rows };
        for r in rows { eng.on_row(r); }
        eng.tick(tm::utc_to_et(t));
        let evs = eng.take_events();
        if !eng.attempts.is_empty() || evs.iter().any(|e| matches!(e, crate::engine::Event::Trade(_))) { started = true; break; }
    }
    assert!(started, "engine never traded the newly listed market; counters {:?}", eng.counters);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reload_keeps_row_dedup_for_unchanged_markets() {
    let a = mjson("m1", "KX-A", "s-a", "2026-12-15T02:00:00Z");
    let d: serde_json::Value = serde_json::from_str(&doc(&[a.clone()])).unwrap();
    let mut mt = Matcher::new(parse_matches(&d), &cats());
    let mut k = KFeed::new(10); k.want("KX-A"); k.on_connect();
    k.handle(br#"{"type":"orderbook_snapshot","seq":1,"msg":{"market_ticker":"KX-A","yes_dollars_fp":[["0.40","10"]],"no_dollars_fp":[["0.55","4"]],"sending_ts_ms":1}}"#, 2.0);
    let mut p = PmBooks::default();
    p.handle(br#"{"marketData":{"marketSlug":"s-a","bids":[{"px":{"value":"0.50"},"qty":"7"}],"offers":[{"px":{"value":"0.52"},"qty":"6"}]}}"#, 3.0);
    let mut strs = crate::row::Interner::default();
    let now = ts("2026-12-15T01:00:00Z");
    assert_eq!(mt.on_book(Venue::Pm, "s-a", tm::utc_to_et(now), now, &k, &p, &mut strs, None).len(), 1);
    let d2: serde_json::Value = serde_json::from_str(&doc(&[mjson("m0", "KX-B", "s-b", "2026-12-15T03:00:00Z"), a])).unwrap();
    mt.replace(parse_matches(&d2), &cats());
    assert!(mt.on_book(Venue::Pm, "s-a", tm::utc_to_et(now), now, &k, &p, &mut strs, None).is_empty(), "same books after reload -> no duplicate row");
}

#[test]
fn expired_market_is_dropped_from_matcher_and_both_feeds() {
    let a = mjson("m-9pm", "KX-9", "btc-9pm", "2026-12-15T02:00:00Z");
    let b = mjson("m-10pm", "KX-10", "btc-10pm", "2026-12-15T03:00:00Z");
    let d: serde_json::Value = serde_json::from_str(&doc(&[a, b])).unwrap();
    let mut u = Universe::default();
    let t0 = ts("2026-12-15T01:30:00Z");
    u.load(parse_matches(&d), t0);
    assert_eq!(u.live_ids(t0).len(), 2);
    assert_eq!(u.live_ids(ts("2026-12-15T02:00:59Z")).len(), 2, "kept until start + 60 s");
    let t1 = ts("2026-12-15T02:01:00Z");
    assert_eq!(u.live_ids(t1), vec!["m-10pm".to_string()]);
    let mut mt = Matcher::new(u.live(t0), &cats());
    let mut k = KFeed::new(300); let mut tks = mt.kalshi_tickers(); tks.sort(); k.sync_to(&tks); k.on_connect();
    let mut id = 0; k.take_cmds(&mut id);
    k.handle(br#"{"type":"subscribed","msg":{"sid":3}}"#, 1.0);
    let mut pl = PmPlanner::default(); let g = PmGate { ramp_stopped: false, rejected: false };
    pl.replan(&set(mt.pm_slugs()), &[], g);
    pl.replan(&set(mt.pm_slugs()), &[true], g);
    mt.replace(u.live(t1), &cats());
    assert_eq!(mt.matches.len(), 1);
    assert!(!mt.index.contains_key(&(Venue::Kalshi, "KX-9".to_string())) && !mt.index.contains_key(&(Venue::Pm, "btc-9pm".to_string())));
    let mut tks = mt.kalshi_tickers(); tks.sort();
    assert_eq!(k.sync_to(&tks), (0, 1, 0));
    assert!(!k.books.contains_key("KX-9"));
    let c = k.take_cmds(&mut id);
    assert_eq!(c.len(), 1); assert!(c[0].contains("delete_markets") && c[0].contains("KX-9") && c[0].contains("\"sids\":[3]"), "{}", c[0]);
    let c = pl.replan(&set(mt.pm_slugs()), &[true], g);
    assert!(matches!(&c[0], PmCmd::Send(0, m) if m.contains("unsubscribe")));
    assert!(matches!(&c[1], PmCmd::Send(0, m) if m.contains("btc-10pm") && !m.contains("btc-9pm")));
    assert_eq!(pl.assigned(), set(vec!["btc-10pm".into()]));
    // a match that leaves the file is kept 120 s (open attempts finish on live books), then dropped
    let mut u2 = Universe::default();
    u2.load(parse_matches(&serde_json::from_str(&doc(&[mjson("x", "KX-X", "s-x", "2026-12-16T00:00:00Z")])).unwrap()), t0);
    u2.load(vec![], t0);
    assert_eq!(u2.live_ids(t0 + 119_000_000).len(), 1);
    assert_eq!(u2.live_ids(t0 + 120_000_000).len(), 0);
}

#[test]
fn kalshi_cap_300_and_one_subscription() {
    let mut k = KFeed::new(300);
    let want: Vec<String> = (0..350).map(|i| format!("KX-{:04}", i)).collect();
    assert_eq!(k.sync_to(&want), (300, 0, 50));
    k.on_connect();
    let mut id = 0;
    let c = k.take_cmds(&mut id); assert_eq!(c.len(), 1); assert!(c[0].contains("\"cmd\":\"subscribe\""));
    // adds/drops before the sid is back wait (no second subscription, no second seq stream)
    k.sync_to(&want[10..].to_vec());
    assert!(k.take_cmds(&mut id).is_empty());
    k.handle(br#"{"type":"subscribed","msg":{"sid":9}}"#, 1.0);
    let c = k.take_cmds(&mut id);
    assert_eq!(c.len(), 2, "{:?}", c);
    assert!(c[0].contains("add_markets") && c[1].contains("delete_markets"));
    assert_eq!(k.wanted.len(), 300);
    assert!(k.take_cmds(&mut id).is_empty(), "nothing more without a change");
}

fn check_invariants(pl: &PmPlanner) {
    for sh in &pl.shards {
        assert!(sh.slots.len() <= PM_SUBS_PER_CONN, "more than 10 subscriptions on a connection");
        for s in &sh.slots { assert!(!s.slugs.is_empty() && s.slugs.len() <= PM_PER_SUB, "slot size {}", s.slugs.len()); }
    }
    assert!(pl.shards.len() <= PM_MAX_CONN);
    let n: usize = pl.shards.iter().map(|s| s.slots.iter().map(|x| x.slugs.len()).sum::<usize>()).sum();
    assert_eq!(n, pl.assigned().len(), "a slug on two slots");
}

#[test]
fn pm_limits_ramp_one_at_a_time_and_stop_at_first_rejection() {
    let g = PmGate { ramp_stopped: false, rejected: false };
    let mut pl = PmPlanner::default();
    let want = slugs(2350, "a");
    // ramp: one Open per replan, and only once every open connection is up
    let c = pl.replan(&want, &[], g);
    assert_eq!(c.iter().filter(|x| matches!(x, PmCmd::Open(_))).count(), 1);
    assert_eq!(pl.overflow.len(), 1350); check_invariants(&pl);
    assert!(pl.replan(&want, &[false], g).is_empty(), "no second connection while the first is still connecting");
    let c = pl.replan(&want, &[true], g);
    assert_eq!(c.iter().filter(|x| matches!(x, PmCmd::Open(1))).count(), 1);
    assert!(c.iter().all(|x| !matches!(x, PmCmd::Send(1, _))), "a connecting shard gets its subs on connect, not queued");
    let c = pl.replan(&want, &[true, true], g);
    assert_eq!(c, vec![PmCmd::Open(2)]);
    assert!(pl.overflow.is_empty()); check_invariants(&pl);
    assert_eq!(pl.connect_msgs(2).len(), 4);
    // mid-run add: tops up the part-full slot on shard 2 (unsubscribe + resubscribe) instead of a new connection
    let mut w2 = want.clone(); w2.insert("new-hourly".into());
    let c = pl.replan(&w2, &[true, true, true], g);
    assert_eq!(c.len(), 2, "{:?}", c);
    assert!(matches!(&c[0], PmCmd::Send(2, m) if m.contains("unsubscribe")) && matches!(&c[1], PmCmd::Send(2, m) if m.contains("new-hourly")));
    check_invariants(&pl);
    // first rejection: ramp stops (no new connection ever), and during the 600 s window nothing new is subscribed
    let big: BTreeSet<String> = w2.iter().cloned().chain(slugs(900, "b")).collect();
    let c = pl.replan(&big, &[true, true, true], PmGate { ramp_stopped: true, rejected: true });
    assert!(c.is_empty(), "{:?}", c); assert_eq!(pl.overflow.len(), 900);
    let c = pl.replan(&big, &[true, true, true], PmGate { ramp_stopped: true, rejected: false });
    assert!(c.iter().all(|x| !matches!(x, PmCmd::Open(_))), "ramp stays stopped after a rejection");
    check_invariants(&pl);
    assert!(pl.overflow.len() > 0 && pl.shards.len() == 3);
    // drops during rejection are still sent (unsubscribe only reduces load)
    let c = pl.replan(&want, &[true, true, true], PmGate { ramp_stopped: true, rejected: true });
    assert!(c.iter().any(|x| matches!(x, PmCmd::Send(_, m) if m.contains("unsubscribe"))));
    check_invariants(&pl);
    // cap: never more than 8 connections however many slugs
    let mut pl = PmPlanner::default(); let huge = slugs(9500, "h");
    let mut up = vec![];
    for _ in 0..12 { pl.replan(&huge, &up, g); up = vec![true; pl.shards.len()]; }
    assert_eq!(pl.shards.len(), 8); assert_eq!(pl.overflow.len(), 9500 - 8000); check_invariants(&pl);
}

#[test]
fn pm_fuzz_churn_keeps_limits_and_bounded_messages() {
    let g = PmGate { ramp_stopped: false, rejected: false };
    let mut pl = PmPlanner::default();
    let mut rng = 12345u64;
    let mut r = || { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; rng };
    let mut want = slugs(1500, "f");
    let mut up: Vec<bool> = vec![];
    for step in 0..200 {
        // churn like hourly listings: a few new, a few expired
        let n_add = (r() % 30) as usize; let n_rm = (r() % 30) as usize;
        for i in 0..n_add { want.insert(format!("n{}-{}", step, i)); }
        let rm: Vec<String> = want.iter().filter(|_| r() % 1000 < (n_rm as u64)).cloned().collect();
        for x in rm { want.remove(&x); }
        let c = pl.replan(&want, &up, g);
        assert!(c.iter().filter(|x| matches!(x, PmCmd::Open(_))).count() <= 1);
        // every message is for an up shard; at most 2 per touched slot + 1 per new slot
        let sends = c.iter().filter(|x| matches!(x, PmCmd::Send(..))).count();
        assert!(sends <= 4 * PM_SUBS_PER_CONN * pl.shards.len(), "step {} sent {}", step, sends);
        for x in &c { if let PmCmd::Send(ci, _) = x { assert!(up.get(*ci).copied().unwrap_or(false)); } }
        check_invariants(&pl);
        up = vec![true; pl.shards.len()];
        if pl.overflow.is_empty() { assert_eq!(pl.assigned(), want, "step {}", step); }
    }
}
