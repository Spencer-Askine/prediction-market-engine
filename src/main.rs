//! pmr: the Rust trader core on live venue feeds. Reads Kalshi WS + Polymarket US WS directly (never the logger CSV),
//! matches in-process, decides inline on the same thread, and writes every trade/settle/halt/order record as JSONL.
//! Modes: paper (sim fills, realistic Kalshi model) and dry (every live pre-trade check + exact signed request bytes,
//! nothing sent), and live (real orders through the ported pt129 clients in src/live).
//!
//! Live needs ALL of: a binary built with --features live (otherwise the TLS order path does not exist), the --live
//! flag, the live Discord webhook file (live_discord_webhook_file; refuses without it, as run.check_live_webhook),
//! config kalshi_exec "live" AND
//! pm_us.mode "live" (a real leg is never paired with a simulated one), and then every pt129 client gate at startup
//! (live_enabled, arm file + phrase, keys, state_dir, no kill file, date guard, maintenance, clock skew, empty journal).
//! Any failed startup check exits without sending anything, as run.py does.
//!
//! usage: pmr --config config.json --matches stream-matches.json --mode paper|dry|live [--live]
//!            --out records.jsonl [--duration-s N] [--no-lifecycle] [--no-slug-derive]
use pm_rust::config::FullCfg;
use pm_rust::engine::{Engine, Event, ExecMode, VenueExec};
use pm_rust::exec::{ClientExec, Shared};
use pm_rust::feeds::{self, wall_ms, PmConnState};
use pm_rust::fees::Venue;
use pm_rust::ipc::Sink;
use pm_rust::kbook::KFeedSet;
use pm_rust::live::{self, liveexec::{Client, LiveExec}};
use pm_rust::maker::{MakerAction, MakerManager, PairQuoteInput};
use pm_rust::matcher::Matcher;
use pm_rust::pmbook::PmBooks;
use pm_rust::sign::Signer;
use pm_rust::tm;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

fn arg(a: &[String], k: &str) -> Option<String> { a.iter().position(|x| x == k).and_then(|i| a.get(i + 1)).cloned() }
fn read_secret(p: &Option<String>, what: &str) -> Result<String, String> {
    let p = p.as_ref().ok_or(format!("{} path missing in config", what))?;
    std::fs::read_to_string(p).map_err(|_| format!("cannot read {} (path in config)", what))
}

/// Both live venue executors, linked (shared daily loss + unhedged caps), each through its startup checks.
fn build_live(cfg: &FullCfg, raw: &serde_json::Value, book: Rc<RefCell<pm_rust::notify::AlertBook>>) -> Result<(LiveExec, LiveExec), String> {
    let kx_mode = raw.get("kalshi_exec").and_then(|x| x.as_str()).unwrap_or("paper");
    let pm_mode = raw["pm_us"].get("mode").and_then(|x| x.as_str()).unwrap_or("off");
    if kx_mode != "live" || pm_mode != "live" {
        return Err(format!("pm_us.mode={:?} and kalshi_exec={:?}; live needs BOTH legs live", pm_mode, kx_mode));
    }
    let base = raw["kalshi"].get("base_url").and_then(|x| x.as_str()).unwrap_or("https://external-api.kalshi.com/trade-api/v2").trim_end_matches('/').to_string();
    let khost: &'static str = live::kalshi::HOSTS.iter().copied().find(|h| base == format!("https://{}{}", h, live::kalshi::PATH_PREFIX))
        .ok_or(format!("Kalshi base_url {} is not a production Trade API base", base))?;
    let ks = Signer::kalshi_from_pem(&read_secret(&cfg.kalshi.key_id_path, "Kalshi key id")?, &read_secret(&cfg.kalshi.private_key_path, "Kalshi private key")?)?;
    let ps = Signer::pm_from_b64(&read_secret(&cfg.pm_us.key_id_path, "Polymarket US key id")?, &read_secret(&cfg.pm_us.secret_key_path, "Polymarket US secret")?)?;
    let kx_extra = live::kalshi::KExtra::from_json(&raw["kalshi"]);
    let px_extra = live::pm::PExtra::from_json(&raw["pm_us"]);
    let clock: Rc<dyn live::clock::Clock> = Rc::new(live::clock::SysClock::new());
    let khttp = live::http::KeepAlive::new(vec![khost], "pmr-kalshi/1.0", kx_extra.keepalive_idle_s);
    let phttp = live::http::KeepAlive::new(vec![live::pm::API_HOST, live::pm::GATEWAY_HOST], "pmr-pmus/1.0", px_extra.keepalive_idle_s);
    let kc = live::kalshi::KalshiClient::new(live::common::Mode::Live, cfg.kalshi.clone(), kx_extra, khost, Some(ks), Box::new(khttp), clock.clone()).map_err(|e| e.to_string())?;
    let pc = live::pm::PmClient::new(live::common::Mode::Live, cfg.pm_us.clone(), px_extra, Some(ps), Box::new(phttp), clock).map_err(|e| e.to_string())?;
    let cats = &cfg.engine.categories;
    let category = if cats.len() == 1 { Some(cats[0].clone()) } else { None };
    let lg = |tag: &'static str| -> Box<dyn FnMut(String)> { Box::new(move |s: String| { let _ = tag; eprintln!("{} {}", tm::fmt_ms(tm::now_et()), s) }) };
    let mut kx = LiveExec::new(Client::K(Box::new(kc)), category.clone(), lg("KALSHI"));
    // r18: own read-only PM private order stream on a separate thread, used only to prove an ambiguous IOC create
    // expired with 0 filled (never on the normal order path).
    let mut pc = pc;
    pc.ioc_obs = match Signer::pm_from_b64(&read_secret(&cfg.pm_us.key_id_path, "Polymarket US key id").unwrap_or_default(), &read_secret(&cfg.pm_us.secret_key_path, "Polymarket US secret").unwrap_or_default()) {
        Ok(obs_sig) => { pm_rust::live::pm_priv_obs::start(obs_sig); true }
        Err(_) => false,
    };
    let mut px = LiveExec::new(Client::P(Box::new(pc)), category, lg("PMUS"));
    kx.alerts = Some(book.clone()); px.alerts = Some(book);
    live::liveexec::link(&mut kx, &mut px);
    if !kx.startup() { return Err(format!("Kalshi startup: {}", kx.halted_why.clone().unwrap_or_default())); }
    if !px.startup() { return Err(format!("PM US startup: {}", px.halted_why.clone().unwrap_or_default())); }
    Ok((kx, px))
}

/// Kalshi changes applied per 5 ms tick while a swap is in progress (bounds the time any one tick spends on discovery)
const K_CHUNK_DEL: usize = 32;
const K_CHUNK_ADD: usize = 16;
/// A swap being applied over several ticks (see the main loop).
struct SwapWork { gen: u64, add: Vec<String>, del: Vec<String>, pm: pm_rust::discovery::PmPrebuilt, n_old: usize, pa: usize, pd: usize, ka: usize, kd: usize, kr: usize }

fn log_flags(cfg: &FullCfg) {
    eprintln!("{} flags: leg_dispatch={} pm_seq_max_slip_c={} leader_lagger_pm_depth_mult={} pm_prewarm={} pm_max_quote_age_ms={} pm_entry_gate={} pm_entry_max_age_ms={} pm_entry_min_depth_mult={} live_hedge_skip_moved={} live_hedge_vs_unwind={} unwind_start_at_bid={} hedge_early_unwind_s={} hedge_interval_s={} max_edge={} entry_px=[{},{}] crypto_15m={} crypto_15m_exclude={} crypto_15m_prewarm_rollover_s={} entry_cutoff_min_15m={} kalshi_inline_prewarm={}",
        tm::fmt_ms(tm::now_et()), cfg.engine.leg_dispatch,
        cfg.engine.pm_seq_max_slip_c.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.leader_lagger_pm_depth_mult, cfg.engine.pm_prewarm,
        cfg.engine.pm_max_quote_age_ms.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.pm_entry_gate, cfg.engine.pm_entry_max_age_ms, cfg.engine.pm_entry_min_depth_mult, cfg.engine.live_hedge_skip_moved, cfg.engine.live_hedge_vs_unwind,
        cfg.engine.unwind_start_at_bid,
        cfg.engine.hedge_early_unwind_s.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.hedge_interval_s.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.max_edge.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.entry_min_px.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.entry_max_px.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.crypto_15m,
        if cfg.engine.crypto_15m_exclude.is_empty() { "none".to_string() } else { cfg.engine.crypto_15m_exclude.join(",") },
        cfg.engine.crypto_15m_prewarm_rollover_s,
        cfg.engine.entry_cutoff_min_15m.map_or("off".to_string(), |x| format!("{}", x)),
        cfg.engine.kalshi_inline_prewarm);
    if cfg.maker.enabled {
        eprintln!("{} maker: enabled=true dry_run={} exclude_15m={} min_edge_pct={:.4} max_order_usd={:.2} max_open_orders={} max_open_usd={:.2} min_kalshi_depth_mult={:.2} (eff={:.2}) cancel_before_expiry_s={:.0}",
            tm::fmt_ms(tm::now_et()), cfg.maker.dry_run, cfg.maker.exclude_15m, cfg.maker.min_edge_pct,
            cfg.maker.max_order_usd, cfg.maker.max_open_orders, cfg.maker.max_open_usd,
            cfg.maker.min_kalshi_depth_mult, cfg.maker.min_kalshi_depth_mult.max(pm_rust::maker::MIN_KALSHI_DEPTH_MULT_FLOOR),
            cfg.maker.cancel_before_expiry_s);
    }
}

static SHUTDOWN_REQ: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn handle_shutdown_signal(_sig: std::os::raw::c_int) {
    SHUTDOWN_REQ.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(unix)]
fn install_signal_handlers() {
    extern "C" {
        fn signal(sig: std::os::raw::c_int, handler: extern "C" fn(std::os::raw::c_int)) -> usize;
    }
    const SIGINT: std::os::raw::c_int = 2;
    const SIGTERM: std::os::raw::c_int = 15;
    unsafe {
        signal(SIGINT, handle_shutdown_signal);
        signal(SIGTERM, handle_shutdown_signal);
    }
}

#[cfg(not(unix))]
fn install_signal_handlers() {}

/// Dispatch MakerManager actions iteratively (bounded worklist, no unbounded recursion)
/// to either dry-run logs or dedicated live post/cancel workers + Kalshi FOK hedge / PM unwind.
const MAKER_MS_EPOCH_OFFSET: f64 = 1_000_000_000.0;
fn maker_ms() -> f64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    // Offset so (now_ms - age) never needs clamping at startup (a 0 clamp hid stale Kalshi books for ~2 s).
    MAKER_MS_EPOCH_OFFSET + START.get_or_init(std::time::Instant::now).elapsed().as_secs_f64() * 1000.0
}

thread_local! {
    /// r17: maker_ms() deadline until which Maker yields the shared 1/s PM US entry slot to Taker.
    static TAKER_PRIORITY_UNTIL_MS: Cell<f64> = const { Cell::new(0.0) };
    /// r17: last seen (attempts, skip_throttle_busy) taker counters.
    static TAKER_SEEN: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}
/// r17: Taker-priority reservation window (one PM entry slot).
const TAKER_PRIORITY_WINDOW_MS: f64 = 1_000.0;

/// r17: called after Taker processed book rows. If Taker started an attempt or was dropped by the shared
/// throttle since the last call, reserve the next PM entry slot window for Taker so Maker posts yield.
fn note_taker_activity(en: &Engine) {
    let cur = (en.counter_total("attempts"), en.counter_total("skip_throttle_busy"));
    let prev = TAKER_SEEN.with(|c| c.replace(cur));
    if cur.0 > prev.0 || cur.1 > prev.1 {
        let until = maker_ms() + TAKER_PRIORITY_WINDOW_MS;
        TAKER_PRIORITY_UNTIL_MS.with(|c| { if until > c.get() { c.set(until); } });
    }
}
#[inline]
fn taker_priority_active() -> bool { maker_ms() < TAKER_PRIORITY_UNTIL_MS.with(|c| c.get()) }

/// r17: Maker's Kalshi feed is live for a ticker when its shard is connected, the book is seq_ok (snapshot
/// loaded, no sequence gap), and the shard received a frame within MAX_QUOTE_AGE_MS. Per-market delta age is
/// not used: a quiet strike simply has no deltas.
fn maker_kalshi_book_live(kf: &KFeedSet, tk: &str, now_ms: f64) -> bool {
    for s in &kf.shards {
        if let Some(b) = s.books.get(tk) {
            let conn_age = s.last_recv_ms.map(|r| (now_ms - r).max(0.0)).unwrap_or(f64::INFINITY);
            return s.connected && b.seq_ok && conn_age <= pm_rust::maker::MAX_QUOTE_AGE_MS;
        }
    }
    false
}

fn dispatch_maker_actions(
    actions: Vec<MakerAction>,
    live_maker: bool,
    mm: &Rc<RefCell<MakerManager>>,
    post_tx: &Option<std::sync::mpsc::Sender<live::maker_worker::MakerPostCmd>>,
    cancel_tx: &Option<std::sync::mpsc::Sender<live::maker_worker::MakerCancelCmd>>,
    maker_abort: &std::sync::Arc<std::sync::atomic::AtomicU64>,
    eng: &Rc<RefCell<Engine>>,
    kfeed: &Rc<RefCell<KFeedSet>>,
    pm: &Rc<RefCell<PmBooks>>,
    log: &Rc<dyn Fn(String)>,
    alerts: &Rc<RefCell<Option<pm_rust::notify::LiveAlerts>>>,
) {
    use pm_rust::engine::{Action, Bbo, ExecOutcome, OrderReq, Purpose, Tif};
    let mut queue: std::collections::VecDeque<MakerAction> = actions.into();
    let mut posts_processed = 0usize;
    const MAX_POSTS_PER_CALL: usize = 64;
    while let Some(act) = queue.pop_front() {
        // Never drop safety-critical hedges, cancels, or unwinds at the worklist cap; only bound new PostOrder spam.
        if matches!(act, MakerAction::PostOrder { .. }) {
            if posts_processed >= MAX_POSTS_PER_CALL || SHUTDOWN_REQ.load(std::sync::atomic::Ordering::Acquire) || mm.borrow().risk_blocked() {
                if let MakerAction::PostOrder { idem_key, .. } = act {
                    mm.borrow_mut().abort_local_post(&idem_key);
                }
                log("[MAKER] post gate closed or worklist full, skipping PostOrder".into());
                continue;
            }
            posts_processed += 1;
        }
        let now_ms = maker_ms();
        match act {
            MakerAction::PostOrder { match_id, slug, kalshi_ticker, pm_yes, pm_yes_px, qty, expiration_time_ms, idem_key, pm_cost_usd, k_cost_usd, est_cost_usd } => {
                // Never overlap with an active taker Attempt or open Position on the same match_id
                // (prevents double-stacking and ASK netting against an open long YES position).
                let has_taker_overlap = {
                    let en = eng.borrow();
                    en.attempts.iter().any(|(_, a)| en.strs.s(a.m) == match_id)
                        || en.positions.iter().any(|p| en.strs.s(p.m) == match_id)
                };
                if has_taker_overlap {
                    mm.borrow_mut().abort_local_post(&idem_key);
                    continue;
                }
                if !live_maker {
                    log(format!("[MAKER DRY] POST {} slug={} k={} side={} yes_px={:.2} qty={:.0} pm=${:.2} k=${:.2} exp={}",
                        match_id, slug, kalshi_ticker, if pm_yes { "BID" } else { "ASK" }, pm_yes_px, qty, pm_cost_usd, k_cost_usd, expiration_time_ms));
                    let fa = mm.borrow_mut().on_post_ack(&idem_key, Some(format!("dry-{}", idem_key)), true, false, false, false, now_ms);
                    queue.extend(fa);
                    continue;
                }
                let (mm_open_usd, mm_open_pm_usd, mm_open_k_usd) = {
                    let mref = mm.borrow();
                    (mref.open_usd(), mref.open_pm_usd(), mref.open_k_usd())
                };
                let quiet_skip = {
                    let en = eng.borrow();
                    let pm_throttled = en.exs[1].as_ref().is_some_and(|px| px.entry_wait_s() > 0.0);
                    let not_warmed = match (&en.exs[0], &en.exs[1]) {
                        (Some(kx), Some(px)) => !kx.is_warmed(&kalshi_ticker) || !px.is_warmed(&slug),
                        _ => false,
                    };
                    // r17: Taker-first on the shared 1/s PM entry slot; Maker yields quietly (never exceeds 1/s).
                    pm_throttled || not_warmed || taker_priority_active()
                };
                if quiet_skip {
                    mm.borrow_mut().abort_local_post(&idem_key);
                    continue;
                }
                let (gate_err, live_gate_closed): (Option<String>, bool) = {
                    let mut en = eng.borrow_mut();
                    let [k_slot, p_slot] = &mut en.exs;
                    match (k_slot.as_mut(), p_slot.as_mut()) {
                        (Some(kx), Some(px)) => {
                            if kx.halted() || px.halted() {
                                (Some("venue halted".into()), true)
                            } else if !kx.is_warmed(&kalshi_ticker) {
                                (Some(format!("kalshi ticker {} not warmed", kalshi_ticker)), false)
                            } else if !px.is_warmed(&slug) {
                                (Some(format!("pm slug {} not warmed", slug)), false)
                            } else if kx.entry_slots_exhausted() {
                                (Some("kalshi entry order slots exhausted".into()), false)
                            } else if px.entry_slots_exhausted() {
                                (Some("pm entry order slots exhausted".into()), false)
                            } else if px.daily_losses_usd() >= px.daily_loss_limit_usd() - 1e-9 {
                                (Some(format!("daily loss limit reached (${:.2})", px.daily_losses_usd())), true)
                            } else if px.combined_unhedged_usd() + mm_open_usd > px.unhedged_cap_usd() + 1e-9 {
                                (Some(format!("combined unhedged ${:.2} + maker ${:.2} > ${:.2} cap",
                                    px.combined_unhedged_usd(), mm_open_usd, px.unhedged_cap_usd())), false)
                            } else if let Some(pbp) = px.avail_bp_usd(Some(&slug)).filter(|&bp| bp + 1e-9 < mm_open_pm_usd) {
                                (Some(format!("pm avail bp ${:.2} < open maker pm ${:.2}", pbp, mm_open_pm_usd)), false)
                            } else if let Some(kbp) = kx.avail_bp_usd(Some(&kalshi_ticker)).filter(|&bp| bp + 1e-9 < mm_open_k_usd) {
                                (Some(format!("kalshi avail bp ${:.2} < open maker kalshi ${:.2} (this ${:.2})", kbp, mm_open_k_usd, k_cost_usd)), false)
                            } else {
                                let k_gate = kx.live_gate();
                                let p_gate = px.live_gate();
                                match (k_gate, p_gate) {
                                    (Ok((true, _)), Ok((true, _))) => {
                                        if px.reserve_maker(&idem_key, serde_json::json!({
                                            "slug":slug, "pm_yes":pm_yes, "yes_px":pm_yes_px, "qty":qty,
                                            "expiry_ms":expiration_time_ms, "ticker":kalshi_ticker,
                                            "pm_cost":pm_cost_usd, "k_cost":k_cost_usd, "parent":match_id
                                        })) {
                                            (None, false)
                                        } else {
                                            (Some("pm shared daily order slot exhausted".into()), false)
                                        }
                                    }
                                    (Ok((false, why)), _) => (Some(format!("kalshi live_gate closed: {}", why)), true),
                                    (_, Ok((false, why))) => (Some(format!("pm live_gate closed: {}", why)), true),
                                    (Err(e), _) => (Some(format!("kalshi live_gate err: {}", e)), true),
                                    (_, Err(e)) => (Some(format!("pm live_gate err: {}", e)), true),
                                }
                            }
                        }
                        _ => (Some("live executors missing".into()), true),
                    }
                };
                if let Some(why) = gate_err {
                    log(format!("[MAKER] skip POST {} ({}): {}", match_id, slug, why));
                    mm.borrow_mut().abort_local_post(&idem_key);
                    if live_gate_closed {
                        let fa = mm.borrow_mut().cancel_all(now_ms, "live_gate_closed");
                        queue.extend(fa);
                    }
                    continue;
                }
                let journal_sync = eng.borrow().exs[1].as_ref().and_then(|px| px.maker_journal_sync_path());
                if let Some(tx) = post_tx {
                    log(format!("[MAKER] POST {} slug={} k={} side={} yes_px={:.2} qty={:.0} worst_leg=${:.2}",
                        match_id, slug, kalshi_ticker, if pm_yes { "BID" } else { "ASK" }, pm_yes_px, qty, est_cost_usd));
                    if tx.send(live::maker_worker::MakerPostCmd::Post {
                        slug, pm_yes, pm_yes_px, qty, expiration_time_ms, idem_key,
                        enqueued_at: std::time::Instant::now(),
                        ticket: maker_abort.load(std::sync::atomic::Ordering::Acquire),
                        journal_sync,
                    }).is_err() {
                        queue.extend(mm.borrow_mut().trip_circuit_breaker(now_ms, "maker_worker_disconnected".into()));
                    }
                }
            }
            MakerAction::CancelOrder { match_id, order_id, slug, reason } => {
                if !live_maker {
                    log(format!("[MAKER DRY] CANCEL {} ord={} slug={} reason={}", match_id, order_id, slug, reason));
                    let synth = feeds::PmOrderEvt {
                        order_side: None, order_intent: None, order_qty: None,
                        id: order_id, slug, state: "ORDER_STATE_CANCELED".into(),
                        cum_qty: 0.0, leaves_qty: 0.0, avg_px: None, last_shares: 0.0, last_px: None,
                        exec_type: "EXECUTION_TYPE_CANCELED".into(), is_snapshot: false, reject_reason: None,
                    };
                    let fa = mm.borrow_mut().on_order_evt(&synth, now_ms);
                    queue.extend(fa);
                    continue;
                }
                if let Some(tx) = cancel_tx {
                    log(format!("[MAKER] CANCEL {} ord={} slug={} reason={}", match_id, order_id, slug, reason));
                    let _ = tx.send(live::maker_worker::MakerCancelCmd::Cancel { order_id, slug, reason });
                }
            }
            MakerAction::CancelAll { reason } => {
                live::maker_worker::pause_posts(maker_abort, true);
                if !live_maker {
                    log(format!("[MAKER DRY] CANCEL_ALL reason={}", reason));
                    continue;
                }
                if let Some(tx) = cancel_tx {
                    log(format!("[MAKER] CANCEL_ALL reason={}", reason));
                    let _ = tx.send(live::maker_worker::MakerCancelCmd::CancelAll { reason });
                }
            }
            MakerAction::HedgeFill { match_id, pm_slug, pm_yes, kalshi_ticker, kalshi_yes, fill_qty, pm_fill_px, max_kalshi_px, pm_order_id, hedge_seq } => {
                if !live_maker {
                    log(format!("[MAKER DRY] HEDGE#{} {} k={} yes={} qty={:.0} pm_px={:.4} max_k={:.2} pm_ord={}",
                        hedge_seq, match_id, kalshi_ticker, kalshi_yes, fill_qty, pm_fill_px, max_kalshi_px, pm_order_id));
                    continue;
                }
                let aid = format!("mk-{}-{}", pm_order_id, hedge_seq);
                let side_lbl = if kalshi_yes { "Yes maker-hedge" } else { "No maker-hedge" };
                let kbbo = {
                    use pm_rust::kbook::KBooks;
                    let kf = kfeed.borrow();
                    kf.book(&kalshi_ticker).filter(|b| b.seq_ok).map(|b| Bbo {
                        bid: b.best_bid(true).map(|x| x.0),
                        ask: b.ask(true).map(|x| x.0),
                        ts: b.t_recv_ms.map(|ms| ms / 1000.0),
                    })
                };
                let (mut hedged, mut unwound, mut unwind_failed, mut hedge_ambiguous) = (0.0f64, false, false, false);
                let mut residual_only = false;
                // Alert-only accounting (no effect on orders): maker PnL of this hedge outcome.
                let (mut al_pnl, mut al_k_px, mut al_k_fee, mut al_u_qty, mut al_u_notional) = (0.0f64, None::<f64>, 0.0f64, 0.0f64, 0.0f64);
                {
                    let mut en = eng.borrow_mut();
                    let [k_slot, p_slot] = &mut en.exs;
                    // Credit PM signed net position cache from the maker fill so immediate fallback unwind
                    // does not falsely fail locally while REST position lookup catches up (C4).
                    if let Some(px) = p_slot.as_mut() {
                        px.record_external_fill(&pm_slug, pm_yes, Action::Buy, fill_qty, pm_fill_px);
                    }
                    if let Some(kx) = k_slot.as_mut() {
                        kx.open_unhedged(&aid, fill_qty * pm_fill_px);
                        let hedge_px = MakerManager::clamp_kalshi_hedge_px(
                            max_kalshi_px,
                            kalshi_yes,
                            kbbo.as_ref().and_then(|b| b.bid),
                            kbbo.as_ref().and_then(|b| b.ask),
                            kx.collar_ticks(),
                        );
                        let req = OrderReq {
                            attempt_id: &aid, m: 1, market: Some(&kalshi_ticker), stage: "maker_hedge",
                            side: side_lbl, yes: Some(kalshi_yes), price: hedge_px, qty: fill_qty,
                            tif: Tif::Ioc, action: Action::Buy, purpose: Purpose::Hedge,
                            quote_t: None, entry_price: Some(pm_fill_px), bbo: kbbo,
                        };
                        match kx.order_typed(&req) {
                            ExecOutcome::Filled(res) => {
                                hedged = res.filled_qty;
                                let hedged_pnl = res.avg_price.map(|kp| hedged * (1.0 - pm_fill_px - kp) - res.fee_charged);
                                log(format!("[MAKER] HEDGE#{} {} k={} status={} filled={:.2}/{:.2} avg={:?} fee={:.4} pnl={:?} rtt={:.1}ms",
                                    hedge_seq, match_id, kalshi_ticker, res.status, res.filled_qty, fill_qty, res.avg_price, res.fee_charged, hedged_pnl, res.rtt_ms));
                                if let Some(pnl) = hedged_pnl {
                                    if pnl < 0.0 { kx.record_pnl(pnl); }
                                }
                                al_pnl += hedged_pnl.unwrap_or(0.0);
                                al_k_px = res.avg_price;
                                al_k_fee = res.fee_charged;
                                if hedged + 1e-6 >= fill_qty {
                                    kx.close_unhedged(&aid);
                                }
                            }
                            ExecOutcome::LocalRefused => {
                                log(format!("[MAKER] HEDGE#{} {} k={} LOCAL_REFUSED -> unwinding PM", hedge_seq, match_id, kalshi_ticker));
                            }
                            ExecOutcome::AmbiguousHalted => {
                                hedge_ambiguous = true;
                                if let Some(px) = p_slot.as_mut() {
                                    px.halt("ambiguous_kalshi_maker_hedge");
                                }
                                log(format!("[MAKER] CRITICAL HEDGE#{} {} k={} AMBIGUOUS/HALTED -> skipping PM unwind (unhedged kept open) + tripping circuit breaker",
                                    hedge_seq, match_id, kalshi_ticker));
                            }
                        }
                    }
                    let mut rem = (fill_qty - hedged).max(0.0);
                    if rem > 1e-6 && !hedge_ambiguous {
                        if let Some(MakerAction::CancelOrder { match_id: cmid, order_id: coid, slug: cslug, reason }) =
                            mm.borrow_mut().cancel_before_unwind(&pm_order_id, now_ms)
                        {
                            if let Some(tx) = cancel_tx {
                                log(format!("[MAKER] CANCEL {} ord={} slug={} reason={}", cmid, coid, cslug, reason));
                                let _ = tx.send(live::maker_worker::MakerCancelCmd::Cancel { order_id: coid, slug: cslug, reason });
                            }
                        }
                        unwound = true;
                        // Self-contained fallback: pm_slug & pm_yes come from HedgeFill (safe even after ORDER_STATE_FILLED!).
                        // WS tops stall while synchronous order POSTs block, so fetch live REST BBO whenever step >= 1
                        // or the cached WS bid is provably pre-fill stale (> pm_fill_px).
                        if let Some(px) = p_slot.as_mut() {
                            let unwind_cap = px.unwind_cap_usd();
                            let collar_ticks = px.collar_ticks();
                            let (mut sent_px, mut n_sent) = ([0.0f64; 4], 0usize); // r22: prices already sent in this ladder
                            let mut cum_unwind_loss = mm.borrow().unwind_spent.get(&pm_order_id).copied().unwrap_or(0.0);
                            for (step, slip) in MakerManager::MAKER_UNWIND_LADDER.into_iter().enumerate() {
                                if rem <= 1e-6 { break; }
                                // r22 fix: decide the sellable PM quantity BEFORE the $1-cap ladder check, so a
                                // sub-increment residual is kept as residual_only (not a false unwind_failed), and the
                                // cap is budgeted for the quantity actually sold (unwind_qty), not rem.
                                let unwind_qty = MakerManager::pm_unwind_qty(rem, fill_qty);
                                if unwind_qty <= 1e-6 {
                                    // r21: sub-increment residual: never sell paired PM inventory; keep it tracked.
                                    residual_only = true;
                                    break;
                                }
                                let ws_bbo = pm.borrow().tops.get(&pm_slug).map(|t| Bbo { bid: t.bb, ask: t.ba, ts: Some(t.recv_ms / 1000.0) });
                                let need_rest = step > 0 || MakerManager::unwind_ws_bbo_is_stale(
                                    ws_bbo.as_ref().and_then(|b| b.bid),
                                    ws_bbo.as_ref().and_then(|b| b.ask),
                                    pm_yes,
                                    pm_fill_px,
                                );
                                let pbbo = if need_rest {
                                    px.bbo(Some(&pm_slug)).ok().or(ws_bbo)
                                } else {
                                    ws_bbo
                                };
                                let step_px = MakerManager::unwind_step_price(
                                    pbbo.as_ref().and_then(|b| b.bid),
                                    pbbo.as_ref().and_then(|b| b.ask),
                                    pm_yes,
                                    pm_fill_px,
                                    slip,
                                    collar_ticks,
                                );
                                // r22: over the $1 unwind cap -> clamp UP to the lowest price within the cap; stop if none fits.
                                let Some(step_px) = MakerManager::unwind_ladder_step(step_px, pm_fill_px, unwind_qty, cum_unwind_loss, unwind_cap) else {
                                    log(format!("[MAKER] UNWIND#{} step={} {} slug={} no price within the ${:.2} unwind cap (spent ${:.2}) -> stopping",
                                        hedge_seq, step + 1, match_id, pm_slug, unwind_cap, cum_unwind_loss));
                                    break;
                                };
                                if MakerManager::unwind_px_sent(&sent_px, n_sent, step_px) { continue; } // r22: skip duplicate (clamped) price
                                sent_px[n_sent] = step_px; n_sent += 1;
                                let uaid = if step == 0 { aid.clone() } else { format!("{}-u{}", aid, step + 1) };
                                let ureq = OrderReq {
                                    attempt_id: &uaid, m: 2 + step as u32, market: Some(&pm_slug),
                                    stage: if step == 0 { "maker_unwind" } else { "maker_unwind_retry" },
                                    side: if pm_yes { "Yes maker-unwind" } else { "No maker-unwind" },
                                    yes: Some(pm_yes), price: step_px, qty: unwind_qty,
                                    tif: Tif::Ioc, action: Action::Sell, purpose: Purpose::Unwind,
                                    quote_t: None, entry_price: Some(pm_fill_px), bbo: pbbo,
                                };
                                match px.order_typed(&ureq) {
                                    ExecOutcome::Filled(ures) => {
                                        log(format!("[MAKER] UNWIND#{} step={} {} slug={} status={} filled={:.2}/{:.2} avg={:?}",
                                            hedge_seq, step + 1, match_id, pm_slug, ures.status, ures.filled_qty, rem, ures.avg_price));
                                        if let Some(ap) = ures.avg_price {
                                            let pnl = (ap - pm_fill_px) * ures.filled_qty - ures.fee_charged;
                                            if pnl < 0.0 {
                                            cum_unwind_loss += -pnl;
                                            mm.borrow_mut().unwind_spent.insert(pm_order_id.clone(), cum_unwind_loss);
                                        }
                                            px.record_pnl(pnl);
                                            al_pnl += pnl;
                                        }
                                        if ures.filled_qty > 0.0 {
                                            al_u_qty += ures.filled_qty;
                                            al_u_notional += ures.filled_qty * ures.avg_price.unwrap_or(0.0);
                                        }
                                        rem = (rem - ures.filled_qty).max(0.0);
                                    }
                                    ExecOutcome::LocalRefused => {
                                        log(format!("[MAKER] UNWIND#{} step={} {} slug={} LOCAL_REFUSED", hedge_seq, step + 1, match_id, pm_slug));
                                        break;
                                    }
                                    ExecOutcome::AmbiguousHalted => {
                                        log(format!("[MAKER] CRITICAL UNWIND#{} step={} {} slug={} AMBIGUOUS/HALTED -> stopping retry",
                                            hedge_seq, step + 1, match_id, pm_slug));
                                        break;
                                    }
                                }
                            }
                        }
                        if rem <= 1e-6 {
                            if let Some(kx) = k_slot.as_mut() { kx.close_unhedged(&aid); }
                        } else if residual_only {
                            // r21: unhedged entry for aid stays open (tracked); paired contracts were not sold.
                            log(format!("[MAKER] CRITICAL UNWIND#{} {} slug={} residual={:.4} below PM increment {:.0} -> not selling paired PM inventory; kept tracked as unhedged",
                                hedge_seq, match_id, pm_slug, rem, pm_rust::maker::PM_UNWIND_INCREMENT));
                        } else {
                            unwind_failed = true;
                            log(format!("[MAKER] CRITICAL UNWIND FAILED#{} {} slug={} remaining={:.4} -> tripping circuit breaker + CancelAll",
                                hedge_seq, match_id, pm_slug, rem));
                        }
                    }
                }
                let cb_acts = if hedge_ambiguous {
                    mm.borrow_mut().trip_circuit_breaker(now_ms, "ambiguous_kalshi_hedge".into())
                } else {
                    mm.borrow_mut().record_hedge_outcome(unwound, unwind_failed, now_ms)
                };
                queue.extend(cb_acts);
                // Maker Discord card: built after the hedge/unwind orders are done and only queued (try_send)
                // on the notifier worker, so it never blocks the order path.
                if live_maker {
                    if let Some(al) = alerts.borrow_mut().as_mut() {
                        let fully_hedged = !unwound && !hedge_ambiguous && hedged + 1e-6 >= fill_qty;
                        let outcome = if fully_hedged { "hedged" } else if hedge_ambiguous || unwind_failed { "unclear_halt" } else { "unwound" };
                        let now_s = tm::fmt_ms(tm::now_et());
                        let pm_side = format!("{} maker quote", if pm_yes { "Yes" } else { "No" });
                        let k_side = format!("{} maker-hedge", if kalshi_yes { "Yes" } else { "No" });
                        let rec = serde_json::json!({
                            "style": "maker", "trade_id": aid, "outcome": outcome, "match_id": match_id,
                            "event": match_id, "trade_date": now_s.chars().take(10).collect::<String>(),
                            "t_detect": now_s, "t_end": now_s,
                            "leg1_venue": "pm", "leg2_venue": "kalshi", "leg1_side": pm_side, "leg2_side": k_side,
                            "qty_leg1": fill_qty, "leg1_px_seen": pm_fill_px,
                            "qty_hedged": hedged, "leg2_avg_px": al_k_px.map(|x| serde_json::json!(x)).unwrap_or(serde_json::json!("")),
                            "fees_leg1": 0.0, "fees_leg2": al_k_fee, "wagered": fill_qty * pm_fill_px + hedged * al_k_px.unwrap_or(0.0),
                            "unwind_qty": al_u_qty, "unwind_px": if al_u_qty > 0.0 { al_u_notional / al_u_qty } else { 0.0 },
                            "expected_pnl": al_pnl, "pm_slug": pm_slug, "kalshi_ticker": kalshi_ticker,
                            "pm_orders": pm_order_id, "naked_qty": 0,
                        });
                        al.on_maker_outcome(rec);
                    }
                }
            }
            MakerAction::VerifyOrder { match_id, order_id, slug } => {
                if !live_maker {
                    log(format!("[MAKER DRY] VERIFY {} ord={} slug={} (no venue in dry run: fail closed)", match_id, order_id, slug));
                    queue.extend(mm.borrow_mut().on_verify_result(&order_id, Err("dry_run".into()), now_ms));
                    continue;
                }
                log(format!("[MAKER] VERIFY {} ord={} slug={} (authoritative GET /v1/order/{{id}})", match_id, order_id, slug));
                let sent = cancel_tx.as_ref().is_some_and(|tx| tx.send(live::maker_worker::MakerCancelCmd::Verify { order_id: order_id.clone() }).is_ok());
                if !sent {
                    queue.extend(mm.borrow_mut().on_verify_result(&order_id, Err("cancel worker unavailable".into()), now_ms));
                }
            }
            MakerAction::RecordUnhedged { key, slug, pm_yes, qty, usd, reason } => {
                log(format!("[MAKER] CRITICAL unhedged PM inventory {} slug={} yes={} qty={:.4} usd=${:.4} reason={} (not auto-traded; reconcile by hand)",
                    key, slug, pm_yes, qty, usd, reason));
                if live_maker {
                    if let Some(px) = eng.borrow_mut().exs[1].as_mut() { px.open_unhedged(&key, usd); }
                }
            }
            MakerAction::UnwindSublot { match_id, slug, pm_yes, qty, pm_fill_px, pm_order_id } => {
                if !live_maker {
                    log(format!("[MAKER DRY] UNWIND_SUBLOT {} slug={} yes={} qty={:.4} pm_px={:.4} pm_ord={}",
                        match_id, slug, pm_yes, qty, pm_fill_px, pm_order_id));
                    continue;
                }
                let aid = format!("mks-{}", pm_order_id);
                let mut rem = qty;
                let mut sublot_failed = false;
                let (mut sl_pnl, mut sl_u_qty, mut sl_u_notional) = (0.0f64, 0.0f64, 0.0f64);
                {
                    let mut en = eng.borrow_mut();
                    if let Some(px) = en.exs[1].as_mut() {
                        px.record_external_fill(&slug, pm_yes, Action::Buy, qty, pm_fill_px);
                        px.open_unhedged(&aid, qty * pm_fill_px);
                        let unwind_cap = px.unwind_cap_usd();
                        let collar_ticks = px.collar_ticks();
                        let (mut sent_px, mut n_sent) = ([0.0f64; 4], 0usize); // r22: prices already sent in this ladder
                        let mut cum_unwind_loss = mm.borrow().unwind_spent.get(&pm_order_id).copied().unwrap_or(0.0);
                        for (step, slip) in MakerManager::MAKER_UNWIND_LADDER.into_iter().enumerate() {
                            if rem <= 1e-6 { break; }
                            let ws_bbo = pm.borrow().tops.get(&slug).map(|t| Bbo { bid: t.bb, ask: t.ba, ts: Some(t.recv_ms / 1000.0) });
                            let need_rest = step > 0 || MakerManager::unwind_ws_bbo_is_stale(
                                ws_bbo.as_ref().and_then(|b| b.bid),
                                ws_bbo.as_ref().and_then(|b| b.ask),
                                pm_yes,
                                pm_fill_px,
                            );
                            let pbbo = if need_rest {
                                px.bbo(Some(&slug)).ok().or(ws_bbo)
                            } else {
                                ws_bbo
                            };
                            let step_px = MakerManager::unwind_step_price(
                                pbbo.as_ref().and_then(|b| b.bid),
                                pbbo.as_ref().and_then(|b| b.ask),
                                pm_yes,
                                pm_fill_px,
                                slip,
                                collar_ticks,
                            );
                            // r22: over the $1 unwind cap -> clamp UP to the lowest price within the cap; stop if none fits.
                            let Some(step_px) = MakerManager::unwind_ladder_step(step_px, pm_fill_px, rem, cum_unwind_loss, unwind_cap) else {
                                log(format!("[MAKER] UNWIND_SUBLOT step={} {} slug={} no price within the ${:.2} unwind cap (spent ${:.2}) -> stopping",
                                    step + 1, match_id, slug, unwind_cap, cum_unwind_loss));
                                break;
                            };
                            if MakerManager::unwind_px_sent(&sent_px, n_sent, step_px) { continue; } // r22: skip duplicate (clamped) price
                            sent_px[n_sent] = step_px; n_sent += 1;
                            let uaid = if step == 0 { aid.clone() } else { format!("{}-u{}", aid, step + 1) };
                            let ureq = OrderReq {
                                attempt_id: &uaid, m: 1 + step as u32, market: Some(&slug),
                                stage: if step == 0 { "maker_sublot_unwind" } else { "maker_sublot_unwind_retry" },
                                side: if pm_yes { "Yes maker-sublot" } else { "No maker-sublot" },
                                yes: Some(pm_yes), price: step_px, qty: rem,
                                tif: Tif::Ioc, action: Action::Sell, purpose: Purpose::Unwind,
                                quote_t: None, entry_price: Some(pm_fill_px), bbo: pbbo,
                            };
                            match px.order_typed(&ureq) {
                                ExecOutcome::Filled(ures) => {
                                    log(format!("[MAKER] UNWIND_SUBLOT step={} {} slug={} status={} filled={:.4}/{:.4} avg={:?}",
                                        step + 1, match_id, slug, ures.status, ures.filled_qty, rem, ures.avg_price));
                                    if let Some(ap) = ures.avg_price {
                                        let pnl = (ap - pm_fill_px) * ures.filled_qty - ures.fee_charged;
                                        if pnl < 0.0 {
                                            cum_unwind_loss += -pnl;
                                            mm.borrow_mut().unwind_spent.insert(pm_order_id.clone(), cum_unwind_loss);
                                        }
                                        px.record_pnl(pnl);
                                        sl_pnl += pnl;
                                    }
                                    if ures.filled_qty > 0.0 {
                                        sl_u_qty += ures.filled_qty;
                                        sl_u_notional += ures.filled_qty * ures.avg_price.unwrap_or(0.0);
                                    }
                                    rem = (rem - ures.filled_qty).max(0.0);
                                }
                                ExecOutcome::LocalRefused => {
                                    log(format!("[MAKER] UNWIND_SUBLOT step={} {} slug={} LOCAL_REFUSED", step + 1, match_id, slug));
                                    break;
                                }
                                ExecOutcome::AmbiguousHalted => {
                                    log(format!("[MAKER] CRITICAL UNWIND_SUBLOT step={} {} slug={} AMBIGUOUS/HALTED -> stopping retry", step + 1, match_id, slug));
                                    break;
                                }
                            }
                        }
                        if rem <= 1e-6 {
                            px.close_unhedged(&aid);
                        } else {
                            sublot_failed = true;
                            log(format!("[MAKER] CRITICAL UNWIND_SUBLOT FAILED {} slug={} remaining={:.4} -> tripping circuit breaker + CancelAll",
                                match_id, slug, rem));
                        }
                    } else {
                        sublot_failed = true;
                        log(format!("[MAKER] CRITICAL UNWIND_SUBLOT FAILED {} slug={} (no PM executor)", match_id, slug));
                    }
                }
                if sublot_failed {
                    let cb_acts = mm.borrow_mut().record_hedge_outcome(true, true, now_ms);
                    queue.extend(cb_acts);
                }
                // Maker sublot unwind -> misses channel card (never hedged), queued off the order path.
                if live_maker {
                    if let Some(al) = alerts.borrow_mut().as_mut() {
                        let now_s = tm::fmt_ms(tm::now_et());
                        let rec = serde_json::json!({
                            "style": "maker", "trade_id": format!("{}-{}", aid, now_s), "outcome": if sublot_failed { "unclear_halt" } else { "unwound" },
                            "match_id": match_id, "event": match_id, "trade_date": now_s.chars().take(10).collect::<String>(),
                            "t_detect": now_s, "t_end": now_s,
                            "leg1_venue": "pm", "leg2_venue": "kalshi", "leg1_side": format!("{} maker sublot", if pm_yes { "Yes" } else { "No" }),
                            "qty_leg1": qty, "leg1_px_seen": pm_fill_px, "qty_hedged": 0.0, "leg2_avg_px": "",
                            "wagered": qty * pm_fill_px, "unwind_qty": sl_u_qty,
                            "unwind_px": if sl_u_qty > 0.0 { sl_u_notional / sl_u_qty } else { 0.0 },
                            "expected_pnl": sl_pnl, "pm_slug": slug, "pm_orders": pm_order_id, "naked_qty": 0,
                        });
                        al.on_maker_outcome(rec);
                    }
                }
            }
        }
    }
}

fn main() {
    install_signal_handlers();
    let a: Vec<String> = std::env::args().collect();
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mode = arg(&a, "--mode").unwrap_or("paper".into());
    if mode != "paper" && mode != "dry" && mode != "live" { eprintln!("pmr: --mode must be paper, dry or live"); std::process::exit(2); }
    if mode == "live" {
        if !cfg!(feature = "live") { eprintln!("pmr: this binary was built without the 'live' feature, so it cannot send orders; use --mode paper or dry"); std::process::exit(2); }
        if !a.iter().any(|x| x == "--live") { eprintln!("pmr: --mode live also needs the --live flag"); std::process::exit(2); }
    }
    let cfg_path = arg(&a, "--config").expect("--config");
    let mut v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&cfg_path).expect("read config")).expect("config json");
    v["mode"] = mode.clone().into();
    let cfg = FullCfg::from_json(&v.to_string()).expect("config");
    // run.check_live_webhook: live refuses before anything else (keys, feeds, venues) when the live alert webhook file is
    // missing. Paper and dry never build a notifier and never read the webhook files.
    let live_notifier: Option<Rc<pm_rust::notify::Notifier>> = if mode == "live" {
        Some(match pm_rust::notify::make_live_notifier("live", &v, Box::new(|s: String| eprintln!("{} {}", tm::fmt_ms(tm::now_et()), s)), Box::new(tm::now_et),
                                                           Box::new(|| Box::new(pm_rust::notify::KeepAlivePoster::new()) as Box<dyn pm_rust::notify::Poster>)) {
            Ok(Some(n)) => Rc::new(n),
            Ok(None) => unreachable!(),
            Err(why) => { eprintln!("pmr: live refused: {}", why); std::process::exit(2); }
        })
    } else { None };
    let matches_path = arg(&a, "--matches").expect("--matches");
    let mut mt_seen: Option<std::time::SystemTime> = None;
    let first = pm_rust::discovery::poll_once(&matches_path, &mut mt_seen).unwrap_or_else(|| { eprintln!("pmr: cannot read/parse {}", matches_path); std::process::exit(2) });
    let mut seed = first.matches;
    pm_rust::lifecycle::CRYPTO_15M.store(cfg.engine.crypto_15m, std::sync::atomic::Ordering::Relaxed);
    pm_rust::lifecycle::CRYPTO_15M_PREWARM_ROLLOVER_S.store(cfg.engine.crypto_15m_prewarm_rollover_s as u64, std::sync::atomic::Ordering::Relaxed);
    pm_rust::lifecycle::CRYPTO_15M_ONLY.store(cfg.engine.crypto_15m_only, std::sync::atomic::Ordering::Relaxed);
    pm_rust::lifecycle::set_crypto_15m_exclude(&cfg.engine.crypto_15m_exclude);
    if cfg.engine.crypto_15m {
        if cfg.engine.crypto_15m_only {
            seed.retain(pm_rust::lifecycle::in_crypto_15m_scope);
        }
        let now_u = tm::now_utc();
        let existing: std::collections::HashSet<String> = seed.iter().map(|m| m.id.clone()).collect();
        for m in pm_rust::lifecycle::seed_crypto_15m_with_prewarm(now_u, cfg.engine.crypto_15m_prewarm_rollover_s) {
            if !existing.contains(&m.id) { seed.push(m); }
        }
    }
    let mut universe = pm_rust::discovery::Universe::default();
    universe.load(seed.clone(), tm::now_utc());
    let out = arg(&a, "--out").unwrap_or("pmr-records.jsonl".into());
    let duration_s: Option<f64> = arg(&a, "--duration-s").and_then(|s| s.parse().ok());

    let ksig = Rc::new(Signer::kalshi_from_pem(&read_secret(&cfg.kalshi.key_id_path, "Kalshi key id").unwrap(), &read_secret(&cfg.kalshi.private_key_path, "Kalshi private key").unwrap()).unwrap_or_else(|e| { eprintln!("pmr: {}", e); std::process::exit(2) }));
    let psig = Rc::new(Signer::pm_from_b64(&read_secret(&cfg.pm_us.key_id_path, "Polymarket US key id").unwrap(), &read_secret(&cfg.pm_us.secret_key_path, "Polymarket US secret").unwrap()).unwrap_or_else(|e| { eprintln!("pmr: {}", e); std::process::exit(2) }));
    if !ksig.is_ed() { eprintln!("pmr: note: Kalshi key is RSA; order signatures cost ~0.6 ms unless pre-signed"); }

    let mut mt0 = Matcher::new(universe.live(tm::now_utc()), &cfg.engine.categories);
    mt0.row_on_size_change = a.iter().any(|x| x == "--rows-on-size");
    let matcher = Rc::new(RefCell::new(mt0));
    let kconns = (cfg.kfeed_connections as usize).clamp(1, 4);
    let kfeed = Rc::new(RefCell::new(KFeedSet::new(cfg.kfeed_max_tickers as usize, kconns)));
    let mut tks = matcher.borrow().kalshi_tickers(); tks.sort();
    if tks.len() > cfg.kfeed_max_tickers as usize * kconns { eprintln!("pmr: {} Kalshi tickers matched, subscribing the first {}", tks.len(), cfg.kfeed_max_tickers as usize * kconns); }
    kfeed.borrow_mut().sync_to(&tks);
    let slugs = matcher.borrow().pm_slugs();
    eprintln!("{} pmr {} start: {} matches in {:?}, {} Kalshi tickers ({}), {} PM US slugs ({} connection(s)), kalshi key {}",
        tm::fmt_ms(tm::now_et()), mode, matcher.borrow().matches.len(), cfg.engine.categories, kfeed.borrow().wanted_len(),
        { let k = kfeed.borrow(); if k.n_active() <= 1 { "1 WS".to_string() } else { format!("{} WS: {}", k.n_active(), k.shards.iter().filter(|s| !s.wanted.is_empty()).map(|s| s.wanted.len().to_string()).collect::<Vec<_>>().join("+")) } }, slugs.len(), feeds::plan_pm(&slugs).len(), if ksig.is_ed() { "ed25519" } else { "rsa" });
    if a.iter().any(|x| x == "--check") { return; }
    let status_path = arg(&a, "--status-file");
    let rows_n = Rc::new(Cell::new(0u64));
    let pm = Rc::new(RefCell::new(PmBooks::default()));
    let pm_state = Rc::new(RefCell::new(PmConnState { connected: vec![], rejected_until_ms: 0.0, ramp_stopped: false }));

    let mut e = Engine::new(cfg.engine.clone());
    e.wall_now = Box::new(tm::now_et);
    { let kf = kfeed.clone(); e.kview_live = Some(Box::new(move |strs, tk, yes| tk.map(|t| kf.borrow().view(strs.s(t), yes, wall_ms())))); }
    { let pb = pm.clone(); e.pview_live = Some(Box::new(move |strs, ip| ip.and_then(|i| pb.borrow().tops.get(strs.s(i)).map(|t| wall_ms() - t.recv_ms)))); }
    {
        let kf = kfeed.clone();
        let pb = pm.clone();
        e.bbo_live = Some(Box::new(move |strs, venue, id| {
            let i = id?;
            let s = strs.s(i);
            match venue {
                Venue::Kalshi => {
                    use pm_rust::kbook::KBooks;
                    let k = kf.borrow();
                    let b = k.book(s)?;
                    if !b.seq_ok { return None; }
                    let ts = b.t_recv_ms.map(|ms| ms / 1000.0)?;
                    let bid = b.best_bid(true).map(|x| x.0);
                    let ask = b.ask(true).map(|x| x.0);
                    Some(pm_rust::engine::Bbo { bid, ask, ts: Some(ts) })
                }
                Venue::Pm => {
                    let p = pb.borrow();
                    let t = p.tops.get(s)?;
                    Some(pm_rust::engine::Bbo { bid: t.bb, ask: t.ba, ts: Some(t.recv_ms / 1000.0) })
                }
                _ => None,
            }
        }));
    }
    e.timing_log = Some(Box::new(|s: String| eprintln!("{} {}", tm::fmt_ms(tm::now_et()), s)));
    log_flags(&cfg);
    let clock_s = Rc::new(Cell::new(wall_ms() / 1000.0));
    let et_day = Rc::new(RefCell::new(tm::date_str(tm::now_et())));
    if mode == "dry" {
        let sh = Rc::new(RefCell::new(Shared::default()));
        let kx: Box<dyn VenueExec> = Box::new(ClientExec::new(Venue::Kalshi, ExecMode::Dry, cfg.kalshi.clone(), sh.clone(), clock_s.clone(), et_day.clone(), Some(ksig.clone())));
        let px: Box<dyn VenueExec> = Box::new(ClientExec::new(Venue::Pm, ExecMode::Dry, cfg.pm_us.clone(), sh, clock_s.clone(), et_day.clone(), Some(psig.clone())));
        e.exs = [Some(kx), Some(px)];
    }
    // live alerts: paper and dry never build a notifier (paper posts nothing). Live refuses without the webhook file,
    // checked before any network call.
    let mut alerts: Option<pm_rust::notify::LiveAlerts> = None;
    if mode == "live" {
        let n = live_notifier.clone().expect("live notifier");
        let book = Rc::new(RefCell::new(pm_rust::notify::AlertBook::default()));
        match build_live(&cfg, &v, book.clone()) {
            Ok((mut kx, mut px)) => {
                kx.notifier = Some(n.clone()); px.notifier = Some(n.clone());
                e.exs = [Some(Box::new(kx)), Some(Box::new(px))];
            }
            Err(why) => { eprintln!("pmr: live refused: {}", why); std::process::exit(2); }
        }
        let mut al = pm_rust::notify::LiveAlerts::new(n, book, &v);
        let log_dir = std::path::Path::new(&out).parent().unwrap_or_else(|| std::path::Path::new(r"C:\pm-engine\pm-rust-live\logs"));
        al.seed_pnl_from_dir(log_dir, "2026-12-18");
        alerts = Some(al);
    }
    let alerts = Rc::new(RefCell::new(alerts));
    // Observe only when explicitly enabled. No trading code reads observer output.
    if mode == "live" {
        if let Some(path) = arg(&a, "--observe-fills") {
            let start = || -> Result<(),String> {
                let k = Signer::kalshi_from_pem(&read_secret(&cfg.kalshi.key_id_path,"Kalshi")?,&read_secret(&cfg.kalshi.private_key_path,"Kalshi")?)?;
                let p = Signer::pm_from_b64(&read_secret(&cfg.pm_us.key_id_path,"PM")?,&read_secret(&cfg.pm_us.secret_key_path,"PM")?)?;
                pm_rust::fill_probe::start(std::path::Path::new(&path), k,p,tks.clone())
            };
            if start().is_err(){eprintln!("fill observer failed to start; trading configuration unchanged");}
        }
    }
    // pm_prewarm (live only): a worker thread reads PM US market metadata / the balance when slugs are subscribed or
    // swapped in, so the first order on a new slug has nothing to fetch. Event-driven only (no refresh loop).
    let prewarm: Option<(std::sync::mpsc::Sender<Vec<String>>, std::sync::mpsc::Receiver<pm_rust::live::prewarm::Warm>)> = if mode == "live" && cfg.engine.pm_prewarm {
        let (kid, sec) = (read_secret(&cfg.pm_us.key_id_path, "Polymarket US key id").unwrap(), read_secret(&cfg.pm_us.secret_key_path, "Polymarket US secret").unwrap());
        Some(pm_rust::live::prewarm::spawn(kid, sec, cfg.pm_us.http_timeout_s, pm_rust::live::pm::PExtra::from_json(&v["pm_us"]).balance_cache_s, None))
    } else { None };
    if let Some((tx, _)) = &prewarm { let _ = tx.send(slugs.clone()); }
    // k_prewarm (live only): background worker fetches Kalshi exchange status, shard balance, and market metadata so
    // on_row() never stalls the Tokio WebSocket loop.
    let kprewarm: Option<(std::sync::mpsc::Sender<Vec<String>>, std::sync::mpsc::Receiver<pm_rust::live::prewarm::KWarm>)> = if mode == "live" && cfg.kalshi.presend_cache_keep {
        let base = v["kalshi"].get("base_url").and_then(|x| x.as_str()).unwrap_or("https://external-api.kalshi.com/trade-api/v2").trim_end_matches('/').to_string();
        let khost: &'static str = live::kalshi::HOSTS.iter().copied().find(|h| base == format!("https://{}{}", h, live::kalshi::PATH_PREFIX)).unwrap_or(live::kalshi::HOSTS[0]);
        let (kid, pem) = (read_secret(&cfg.kalshi.key_id_path, "Kalshi key id").unwrap(), read_secret(&cfg.kalshi.private_key_path, "Kalshi private key").unwrap());
        let kx_extra = live::kalshi::KExtra::from_json(&v["kalshi"]);
        let shard_hint = if cfg.engine.categories.len() == 1 { cfg.kalshi.shard_by_category.get(&cfg.engine.categories[0].to_lowercase()).copied() } else { None };
        e.cfg.kalshi_inline_prewarm = false;
        Some(pm_rust::live::prewarm::spawn_kalshi(khost, kid, pem, cfg.kalshi.http_timeout_s, cfg.kalshi.reads_per_s, kx_extra.subaccount, shard_hint, None))
    } else { None };
    if let Some((tx, _)) = &kprewarm { let _ = tx.send(tks.clone()); }
    let eng = Rc::new(RefCell::new(e));
    let sink = Rc::new(RefCell::new(Sink::file(&out, &mode).expect("open --out")));
    let log: Rc<dyn Fn(String)> = Rc::new(|s: String| eprintln!("{} {}", tm::fmt_ms(tm::now_et()), s));
    let maker_enabled = cfg.maker.enabled;
    let live_maker = maker_enabled && mode == "live" && !cfg.maker.dry_run;
    let max_maker_posts = cfg.pm_us.max_orders_per_day.saturating_sub(cfg.pm_us.exit_order_reserve);
    let maker_mgr = Rc::new(RefCell::new(MakerManager::new(cfg.maker.clone(), max_maker_posts)));
    let (maker_post_tx, maker_cancel_tx, maker_rx, maker_abort) = if live_maker {
        let (kid, sec) = (read_secret(&cfg.pm_us.key_id_path, "Polymarket US key id").unwrap(), read_secret(&cfg.pm_us.secret_key_path, "Polymarket US secret").unwrap());
        let w = live::maker_worker::spawn(kid, sec, cfg.pm_us.http_timeout_s, None);
        (Some(w.post_tx), Some(w.cancel_tx), Some(w.rx), w.abort)
    } else { (None, None, None, std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0))) };
    if live_maker {
        // The maker reservation fsync runs on the post worker (before its wire POST), never on this event loop.
        if let Some(px) = eng.borrow_mut().exs[1].as_mut() { px.set_maker_defer_fsync(true); }
    }
    let maker_post_tx = Rc::new(maker_post_tx);
    let maker_cancel_tx = Rc::new(maker_cancel_tx);

    let on_book: feeds::OnBook = {
        let (eng, matcher, kfeed, pm, sink, log, rows_n, alerts, maker_mgr, maker_post_tx, maker_cancel_tx, maker_abort) = (
            eng.clone(), matcher.clone(), kfeed.clone(), pm.clone(), sink.clone(), log.clone(), rows_n.clone(), alerts.clone(), maker_mgr.clone(), maker_post_tx.clone(), maker_cancel_tx.clone(), maker_abort.clone()
        );
        Rc::new(move |venue: Venue, id: &str, recv_ms: f64| {
            let now_utc = tm::now_utc();
            let mut en = eng.borrow_mut();
            let rows = { let kf = kfeed.borrow(); let pb = pm.borrow(); matcher.borrow_mut().on_book(venue, id, tm::utc_to_et(now_utc), now_utc, &*kf, &pb, &mut en.strs, None) };
            let maker_blocks_taker = SHUTDOWN_REQ.load(std::sync::atomic::Ordering::Acquire) || maker_enabled && {
                let mm = maker_mgr.borrow();
                let m_open = mm.open_usd();
                mm.risk_blocked()
                    || (m_open > 0.0
                        && en.exs[1].as_ref().is_some_and(|px| {
                            px.combined_unhedged_usd() + m_open + 2.0 > px.unhedged_cap_usd() + 1e-9
                        }))
            };
            let prev_paused = en.cfg.entries_paused;
            if maker_blocks_taker { en.cfg.entries_paused = true; }
            for r in rows {
                rows_n.set(rows_n.get() + 1);
                if maker_enabled && maker_mgr.borrow().quotes.contains_key(en.strs.s(r.m)) {
                    continue;
                }
                en.on_row(r);
            }
            en.cfg.entries_paused = prev_paused;
            if maker_enabled { note_taker_activity(&en); }
            let evs = en.take_events();
            drop(en);
            for ev in &evs { if let Event::Halt(why) = ev { log(format!("HALT {:?}", why)); } }
            sink.borrow_mut().emit(&evs);
            if let Some(al) = alerts.borrow_mut().as_mut() { al.on_events(&evs); }
            if maker_enabled {
                let inputs: Vec<PairQuoteInput> = {
                    use pm_rust::kbook::KBooks;
                    let mt = matcher.borrow();
                    let kf = kfeed.borrow();
                    let pb = pm.borrow();
                    let mmr = maker_mgr.borrow();
                    let mut out = Vec::new();
                    if let Some(idxs) = mt.index.get(&(venue, id.to_string())) {
                        for &i in idxs {
                            let m = &mt.matches[i];
                            let Some(settle_utc) = m.start_utc else { continue };
                            let Some((_, pm_legs)) = m.legs.iter().find(|x| x.0 == Venue::Pm) else { continue };
                            let Some((_, k_legs)) = m.legs.iter().find(|x| x.0 == Venue::Kalshi) else { continue };
                            for side_i in 0..2 {
                                let pl = &pm_legs[side_i];
                                let kl = &k_legs[1 - side_i];
                                if kl.otk.is_some() { continue; }
                                let (Some(slug), Some(tk)) = (&pl.slug, &kl.tk) else { continue };
                                // r17: connection-level liveness + seq_ok instead of per-market delta age.
                                let k_age_ms = if maker_kalshi_book_live(&kf, tk, recv_ms) { 0.0 } else { 999_999.0 };
                                let (pm_bid, pm_ask, pm_age_ms) = if let Some(top) = pb.tops.get(slug) {
                                    // r24: connection-level PM liveness (mirrors r17 Kalshi) instead of per-slug delta age.
                                    let age = pb.maker_age_ms(slug, recv_ms, pm_rust::maker::MAX_QUOTE_AGE_MS);
                                    if pl.long { (top.bb, top.ba, age) } else {
                                        (top.ba.map(|x| pm_rust::pyfmt::round(1.0 - x, 4)), top.bb.map(|x| pm_rust::pyfmt::round(1.0 - x, 4)), age)
                                    }
                                } else { (None, None, 999_999.0) };
                                // r21: a missing / !seq_ok Kalshi book or no hedge-side ask is still fed to Maker
                                // (k_ask 1.0, size 0) so a resting quote is canceled at once instead of left unhedged.
                                // Depth is summed across Kalshi levels up to the quote's break-even hedge price.
                                let kb = kf.book(tk).filter(|b| b.seq_ok);
                                let (k_ask, k_sz) = match kb.and_then(|b| b.ask(kl.yes).map(|t| (b, t))) {
                                    Some((b, (a, top_sz))) => {
                                        let lim = mmr.kalshi_depth_limit_px(&m.id, pl.long, kl.yes, a, pm_bid, pm_ask);
                                        (a, if a <= lim + 1e-9 { b.depth_up_to(kl.yes, lim) } else { top_sz })
                                    }
                                    None => (1.0, 0.0),
                                };
                                out.push(PairQuoteInput {
                                    match_id: m.id.clone(),
                                    pm_slug: slug.clone(),
                                    kalshi_ticker: tk.clone(),
                                    pm_yes: pl.long,
                                    kalshi_yes: kl.yes,
                                    k_ask,
                                    k_ask_size: k_sz,
                                    pm_bid,
                                    pm_ask,
                                    k_age_ms,
                                    pm_age_ms,
                                    settle_utc,
                                });
                            }
                        }
                    }
                    out
                };
                if !inputs.is_empty() {
                    let mut acts = Vec::new();
                    {
                        let mut mm = maker_mgr.borrow_mut();
                        for inp in &inputs {
                            acts.extend(mm.on_pair_book(inp, now_utc, maker_ms(), || pm_rust::orders::new_cid("pmmk-")));
                        }
                    }
                    if !acts.is_empty() {
                        dispatch_maker_actions(acts, live_maker, &maker_mgr, &maker_post_tx, &maker_cancel_tx, &maker_abort, &eng, &kfeed, &pm, &log, &alerts);
                    }
                }
            }
        })
    };

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let local = tokio::task::LocalSet::new();
    let feed_gate = cfg.feed_gate;
    local.block_on(&rt, async move {
        for ci in 0..kconns { tokio::task::spawn_local(feeds::kalshi_loop(kfeed.clone(), ci, ksig.clone(), on_book.clone(), log.clone())); }
        if maker_enabled {
            let (mm_c, ptx_c, ctx_c, mab_c, eng_c, kf_c, pm_c, log_c, alerts_c) = (
                maker_mgr.clone(), maker_post_tx.clone(), maker_cancel_tx.clone(), maker_abort.clone(), eng.clone(), kfeed.clone(), pm.clone(), log.clone(), alerts.clone()
            );
            let on_priv: Rc<dyn Fn(feeds::PmPrivateEvt)> = Rc::new(move |ev| {
                let acts = match ev {
                    feeds::PmPrivateEvt::Connected => { mm_c.borrow_mut().on_private_ws_connected(); vec![] }
                    feeds::PmPrivateEvt::Disconnected(_) => mm_c.borrow_mut().on_private_ws_disconnected(maker_ms()),
                    feeds::PmPrivateEvt::Order(ord) => {
                        let mut mm = mm_c.borrow_mut();
                        let acts = mm.on_order_evt(&ord, maker_ms());
                        mm.batch_filter(acts)
                    }
                    feeds::PmPrivateEvt::BeginBatch => { mm_c.borrow_mut().begin_fill_batch(); vec![] }
                    feeds::PmPrivateEvt::FlushBatch => mm_c.borrow_mut().end_fill_batch(),
                };
                if !acts.is_empty() {
                    dispatch_maker_actions(acts, live_maker, &mm_c, &ptx_c, &ctx_c, &mab_c, &eng_c, &kf_c, &pm_c, &log_c, &alerts_c);
                }
            });
            tokio::task::spawn_local(feeds::pm_private_loop(psig.clone(), on_priv, log.clone()));
        }
        let mut pmf = feeds::PmFeed::new(pm.clone(), pm_state.clone(), psig.clone(), on_book.clone(), log.clone());
        let pm_want: std::collections::BTreeSet<String> = slugs.into_iter().collect();
        // startup plan: built here once, then the planner moves to the discovery thread (it owns all later planning)
        let mut planner = pm_rust::discovery::PmPlanner::default();
        { let want: Vec<String> = pm_want.iter().cloned().collect();
          let cmds = planner.apply_all(&want, &[], &[], pm_rust::discovery::PmGate { ramp_stopped: false, rejected: false });
          pmf.run_prebuilt(planner.prebuilt(cmds)); }
        // discovery: the logger's stream-matches.json, re-read off the hot path (own thread), applied here between frames
        // discovery thread: Kalshi market_lifecycle_v2 (own WS) U the logger's stream-matches.json + PM crypto catalog.
        // It builds the whole matcher; this loop only moves the prebuilt pieces in (one swap) between frames.
        // lifecycle discovery and PM slug derivation are ON by default; --no-lifecycle / --no-slug-derive turn them off
        // (--slug-derive is still accepted and changes nothing)
        pm_rust::lifecycle::DERIVE_SLUGS.store(!a.iter().any(|x| x == "--no-slug-derive"), std::sync::atomic::Ordering::Relaxed);
        let source = if a.iter().any(|x| x == "--no-lifecycle") { pm_rust::lifecycle::LcSource::None } else {
            pm_rust::lifecycle::LcSource::Kalshi { key_id: read_secret(&cfg.kalshi.key_id_path, "Kalshi key id").unwrap(), pem: read_secret(&cfg.kalshi.private_key_path, "Kalshi private key").unwrap() } };
        let lc_on = !matches!(source, pm_rust::lifecycle::LcSource::None);
        log(format!("discovery: Kalshi lifecycle feed {}, PM slug derivation {}", if lc_on { "ON" } else { "off (--no-lifecycle)" }, if pm_rust::lifecycle::DERIVE_SLUGS.load(std::sync::atomic::Ordering::Relaxed) { "ON" } else { "off (--no-slug-derive)" }));
        let adopted = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut k_refused: Vec<String> = vec![];
        // PM half of a swap runs on the NEXT 5 ms tick, so one tick never does both venues' work
        let mut work: Option<SwapWork> = None;
        let disc_rx = pm_rust::lifecycle::spawn(pm_rust::lifecycle::DiscCfg { catalog_path: pm_rust::lifecycle::catalog_path_for(&matches_path), matches_path: matches_path.clone(),
            categories: cfg.engine.categories.clone(), first_mtime: mt_seen, seed, source, adopted: adopted.clone(), pm: planner, pm_shared: pmf.shared.clone(),
            held: pm_rust::lifecycle::Held { ids: matcher.borrow().matches.iter().map(|m| m.id.clone()).collect(), tickers: matcher.borrow().kalshi_tickers().into_iter().collect(), slugs: pm_want.clone() } }, |s| eprintln!("{} {}", tm::fmt_ms(tm::now_et()), s));
        let (trash_tx, trash_rx) = std::sync::mpsc::channel::<Box<dyn Send>>();
        std::thread::Builder::new().name("free".into()).spawn(move || { while let Ok(m) = trash_rx.recv() { drop(m); } }).unwrap();
        let mut live_n = universe.live_ids(tm::now_utc()).len();
        let (mut lc_only, mut lc_frames, mut swaps) = (0usize, 0u64, 0u64);
        let t_start = wall_ms();
        let mut tick = tokio::time::interval(Duration::from_millis(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_gate: Option<bool> = None;
        let mut last_status = 0.0f64;
        let mut last_warm = 0.0f64;
        let mut trades_n = 0u64;
        let mut stopping: Option<std::time::Instant> = None;
        let mut shutdown_ack = false;
        let mut shutdown_retry_at: Option<std::time::Instant> = None;
        loop {
            tick.tick().await;
            let now = wall_ms();
            clock_s.set(now / 1000.0);
            let net = tm::now_et();
            let today = tm::date_str(net);
            if *et_day.borrow() != today {
                let old = std::mem::replace(&mut *et_day.borrow_mut(), today);
                if let Some(al) = alerts.borrow_mut().as_mut() { al.rollover(&old, &mut eng.borrow_mut()); }
                if maker_enabled { maker_mgr.borrow_mut().reset_daily(); }
            }
            // feed-health gate: no new entries unless both venue feeds are live (open attempts still finish)
            // A swap is applied over several 5 ms ticks so no single tick does much: tick 1 adopts the prebuilt matcher,
            // then Kalshi changes in small chunks (removals first), then the prebuilt PM messages, then the ack (the
            // discovery thread never sends the next swap before the ack, so changes always apply in order).
            if let Some(w) = work.as_mut() {
                if !w.del.is_empty() || !w.add.is_empty() {
                    let (a, d): (Vec<String>, Vec<String>) = if !w.del.is_empty() { (vec![], w.del.drain(..w.del.len().min(K_CHUNK_DEL)).collect()) } else { (w.add.drain(..w.add.len().min(K_CHUNK_ADD)).collect(), vec![]) };
                    let (ka, kd, refused) = kfeed.borrow_mut().apply_diff(&a, &d);
                    w.ka += ka; w.kd += kd; w.kr += refused.len(); k_refused.extend(refused);
                    let _ = trash_tx.send(Box::new((a, d)));
                } else {
                    let w = work.take().unwrap();
                    let n = w.pm.cmds.len();
                    let _ = pmf.run_prebuilt(w.pm);
                    adopted.store(w.gen, std::sync::atomic::Ordering::Release);
                    if w.ka + w.kd + w.kr + w.pa + w.pd + n > 0 || live_n != w.n_old {
                        log(format!("markets: {} live matches (was {}; {} from Kalshi lifecycle); kalshi +{} -{} (wanted {}, {} over the cap); pm +{} -{} slugs, {} ws cmds, {} waiting",
                            live_n, w.n_old, lc_only, w.ka, w.kd, kfeed.borrow().wanted_len(), w.kr, w.pa, w.pd, n, pmf.overflow()));
                    }
                }
            } else if let Ok(sw) = disc_rx.try_recv() {
                swaps += 1;
                let n_old = live_n;
                let (pa, pd) = (sw.pm_add.len(), sw.pm_del.len());
                let (mut add, mut del) = (vec![], vec![]);
                if let Some(new_m) = sw.matcher {
                    live_n = sw.live; lc_only = sw.lc_only; lc_frames = sw.lc_frames;
                    let old = matcher.borrow_mut().adopt_remap(new_m, &sw.remap);
                    if pm_rust::fill_probe::enabled() {
                        pm_rust::fill_probe::scope(matcher.borrow().kalshi_tickers());
                    }
                    k_refused.retain(|t| !sw.k_del.contains(t));
                    add = sw.k_add; del = sw.k_del;
                    if !del.is_empty() || kfeed.borrow().has_room() { add.append(&mut k_refused); }
                    if let Some((tx, _)) = &prewarm { if !sw.pm_add.is_empty() { let _ = tx.send(sw.pm_add.clone()); } }
                    if let Some((tx, _)) = &kprewarm { if !add.is_empty() { let _ = tx.send(add.clone()); } }
                    let _ = trash_tx.send(Box::new((old, sw.remap, sw.pm_add, sw.pm_del)));
                }
                work = Some(SwapWork { gen: sw.gen, add, del, pm: sw.pm, n_old, pa, pd, ka: 0, kd: 0, kr: 0 });
            }
            let k_ok = kfeed.borrow().health(now).0;
            let p_ok = pm.borrow().last_recv_ms.is_some_and(|r| now - r <= 15_000.0);
            let paused = stopping.is_some() || SHUTDOWN_REQ.load(std::sync::atomic::Ordering::Acquire) || (feed_gate && !(k_ok && p_ok));
            if last_gate != Some(paused) { log(format!("feed gate: entries {} (kalshi ok={}, pm ok={})", if paused { "PAUSED" } else { "open" }, k_ok, p_ok)); last_gate = Some(paused); }
            if let Some((_, rx)) = &prewarm {
                while let Ok(w) = rx.try_recv() {
                    if let Some(e) = eng.borrow_mut().exs[1].as_mut() { e.pm_cache_put(&w.metas, w.bal, true); }
                    if !w.errors.is_empty() { log(format!("pm prewarm: {} read error(s), first: {}", w.errors.len(), w.errors[0])); }
                    if let Some((n, ms)) = w.completed { log(format!("pm prewarm: complete ({} market(s) warmed, {} ms)", n, ms)); }
                }
            }
            if let Some((_, rx)) = &kprewarm {
                while let Ok(w) = rx.try_recv() {
                    if let Some(e) = eng.borrow_mut().exs[0].as_mut() { e.k_cache_put(&w.metas, &w.bals, w.exch); }
                    if !w.errors.is_empty() { log(format!("kalshi prewarm: {} read error(s), first: {}", w.errors.len(), w.errors[0])); }
                    if let Some((n, ms)) = w.completed { log(format!("kalshi prewarm: complete ({} market(s) warmed, {} ms)", n, ms)); }
                }
            }
            let taker_blocked_by_maker = maker_enabled && {
                let mm = maker_mgr.borrow();
                let m_open = mm.open_usd();
                mm.risk_blocked()
                    || (m_open > 0.0
                        && eng.borrow().exs[1].as_ref().is_some_and(|px| {
                            px.combined_unhedged_usd() + m_open + 2.0 > px.unhedged_cap_usd() + 1e-9
                        }))
            };
            let evs = { let mut en = eng.borrow_mut(); en.cfg.entries_paused = paused || taker_blocked_by_maker; en.watch_all(); en.tick(net); en.take_events() };
            if maker_enabled {
                let now = maker_ms();
                if let Some(rx) = &maker_rx {
                    while let Ok(resp) = rx.try_recv() {
                        let acts = match resp {
                            live::maker_worker::MakerResp::PostAck { idem_key, order_id, accepted, definite_reject, post_only_rejected, stale_dropped, pending, executions, err } => {
                                if let Some(e) = err { log(format!("[MAKER] POST ack err ({}): {}", idem_key, e)); }
                                if pending { log(format!("[MAKER] POST ack pending=true ({}, ord={:?})", idem_key, order_id)); }
                                let done = !accepted && (definite_reject || stale_dropped);
                                let mut journal_actions = vec![];
                                if (done || accepted) && !eng.borrow_mut().exs[1].as_mut().is_some_and(|px|
                                    px.update_maker(&idem_key, order_id.as_deref(), done)) {
                                    journal_actions = maker_mgr.borrow_mut().trip_circuit_breaker(now, "maker_ack_persistence".into());
                                }
                                let mut a = maker_mgr.borrow_mut().on_post_ack(&idem_key, order_id, accepted, definite_reject, post_only_rejected, stale_dropped, now);
                                a.extend(journal_actions);
                                for ev in &executions {
                                    a.extend(maker_mgr.borrow_mut().on_order_evt(ev, now));
                                }
                                a
                            }
                            live::maker_worker::MakerResp::JournalFault { idem_key, err } => {
                                log(format!("[MAKER] CRITICAL journal fsync failed before POST ({}), not sent: {}", idem_key, err));
                                if let Some(px) = eng.borrow_mut().exs[1].as_mut() { px.latch_journal_fault(&err); }
                                let mut mmb = maker_mgr.borrow_mut();
                                mmb.abort_local_post(&idem_key);
                                mmb.trip_circuit_breaker(now, "maker_journal_fsync".into())
                            }
                            live::maker_worker::MakerResp::VerifyAck { order_id, result } => {
                                if let Err(e) = &result { log(format!("[MAKER] VERIFY err ({}): {}", order_id, e)); }
                                maker_mgr.borrow_mut().on_verify_result(&order_id, result, now)
                            }
                            live::maker_worker::MakerResp::CancelAck { order_id, ok, err } => {
                                if !ok { log(format!("[MAKER] CANCEL ack err ({}): {}", order_id, err.unwrap_or_default())); }
                                maker_mgr.borrow_mut().on_cancel_ack(&order_id, ok, now)
                            }
                            live::maker_worker::MakerResp::CancelAllAck { reason, ok, err } => {
                                if reason == "shutdown_drain" {
                                    shutdown_ack = ok;
                                    if !ok { shutdown_retry_at = Some(std::time::Instant::now() + Duration::from_secs(1)); }
                                }
                                if !ok { log(format!("[MAKER] CANCEL_ALL err: {}", err.unwrap_or_default())); }
                                vec![]
                            }
                        };
                        if !acts.is_empty() {
                            dispatch_maker_actions(acts, live_maker, &maker_mgr, &maker_post_tx, &maker_cancel_tx, &maker_abort, &eng, &kfeed, &pm, &log, &alerts);
                        }
                    }
                }
                // Retire WS-proven terminal intents even while a breaker / Unknown quote is active.
                if live_maker && !maker_mgr.borrow().settled_intents.is_empty() {
                    let acts = maker_mgr.borrow_mut().drain_settled_intents(now, |key, oid| {
                        eng.borrow_mut().exs[1].as_mut().is_some_and(|px| px.update_maker(key, Some(oid), true))
                    });
                    if !acts.is_empty() {
                        dispatch_maker_actions(acts, live_maker, &maker_mgr, &maker_post_tx, &maker_cancel_tx, &maker_abort, &eng, &kfeed, &pm, &log, &alerts);
                    }
                }
                let maker_halt = paused || {
                    let en = eng.borrow();
                    en.exs[0].as_ref().is_some_and(|x| x.halted()) || en.exs[1].as_ref().is_some_and(|x| x.halted())
                };
                let mut m_acts = Vec::new();
                {
                    let mut mm = maker_mgr.borrow_mut();
                    let effective_pause = maker_halt || mm.risk_blocked();
                    live::maker_worker::pause_posts(&maker_abort, effective_pause || !mm.private_ws_connected);
                    if effective_pause && !mm.paused {
                        m_acts.extend(mm.cancel_all(now, "paused_or_halted"));
                    }
                    mm.paused = effective_pause;
                    {
                        let kf = kfeed.borrow();
                        let now_ms = maker_ms();
                        mm.refresh_kalshi_liveness(now_ms, |tk| maker_kalshi_book_live(&kf, tk, wall_ms()));
                    }
                    m_acts.extend(mm.on_tick(tm::now_utc(), maker_ms()));
                }
                if !m_acts.is_empty() {
                    dispatch_maker_actions(m_acts, live_maker, &maker_mgr, &maker_post_tx, &maker_cancel_tx, &maker_abort, &eng, &kfeed, &pm, &log, &alerts);
                }
            }
            trades_n += evs.iter().filter(|e| matches!(e, Event::Trade(_))).count() as u64;
            sink.borrow_mut().emit(&evs);
            if let Some(al) = alerts.borrow_mut().as_mut() { al.on_events(&evs); }
            if mode == "live" && !paused && now - last_warm >= 5_000.0 {
                last_warm = now;
                eng.borrow_mut().warm_idle_conns();
            }
            if now - last_status >= 30_000.0 {
                last_status = now;
                let st = {
                    let kf = kfeed.borrow(); let pb = pm.borrow(); let ps = pm_state.borrow(); let en = eng.borrow();
                    let mut cnt: std::collections::BTreeMap<&str, u64> = Default::default();
                    for d in en.counters.values() { for (k, v) in d { *cnt.entry(k).or_default() += v; } }
                    serde_json::json!({"t_et": tm::fmt_ms(net), "gate_paused": paused,
                        "kalshi": kf.status_json(now),
                        "pm": {"connected": ps.connected.clone(), "ramp_stopped": ps.ramp_stopped, "msgs": pb.msgs, "tops": pb.tops.len(), "last_recv_age_ms": pb.last_recv_ms.map(|r| now - r)},
                        "discovery": {"lifecycle": lc_on, "lifecycle_connected": pm_rust::lifecycle::LC_CONNECTED.load(std::sync::atomic::Ordering::Relaxed), "slug_derive": pm_rust::lifecycle::DERIVE_SLUGS.load(std::sync::atomic::Ordering::Relaxed), "swaps": swaps, "lifecycle_frames": lc_frames, "lifecycle_only_matches": lc_only, "live_matches": live_n, "pm_overflow": pmf.overflow(), "pm_ws_cmds": pmf.sent_n, "pm_slugs_assigned": pmf.assigned_n},
                        "maker": if maker_enabled { let mm = maker_mgr.borrow(); serde_json::json!({"dry_run": !live_maker, "ws_ok": mm.private_ws_connected, "paused": mm.paused, "circuit_broken": mm.circuit_broken_why, "open_quotes": mm.quotes.len(), "open_usd": mm.open_usd(), "posted": mm.stats_posted, "canceled": mm.stats_canceled, "hedged_fills": mm.stats_hedged_fills, "post_only_rejects": mm.stats_post_only_rejects, "skip_maker_below_pm_bid": mm.stats_skip_below_pm_bid, "outbid_reprice": mm.stats_outbid_reprice, "outbid_evict": mm.stats_outbid_evict}) } else { serde_json::Value::Null },
                        "rows": rows_n.get(), "open_attempts": en.attempts.len(), "positions": en.positions.len(), "trades_emitted": trades_n, "counters": cnt})
                };
                let line = st.to_string();
                eprintln!("{} STATUS {}", tm::fmt_ms(net), line);
                if let Some(p) = &status_path { let _ = std::fs::write(p, &line); }
            }
            let sig_stop = SHUTDOWN_REQ.load(std::sync::atomic::Ordering::Relaxed);
            let dur_stop = duration_s.is_some_and(|d| now - t_start > d * 1000.0);
            if sig_stop || dur_stop || stopping.is_some() {
                if !live_maker { break; }
                if stopping.is_none() {
                    stopping = Some(std::time::Instant::now());
                    live::maker_worker::pause_posts(&maker_abort, true);
                    maker_mgr.borrow_mut().paused = true;
                    if let Some(tx) = maker_cancel_tx.as_ref() {
                        let _ = tx.send(live::maker_worker::MakerCancelCmd::CancelAll { reason: "shutdown_drain" });
                    }
                }
                // A failed shutdown CancelAll is retried (1 s spacing) for the whole 20 s drain window.
                if !shutdown_ack && shutdown_retry_at.is_some_and(|t| std::time::Instant::now() >= t) {
                    shutdown_retry_at = None;
                    if let Some(tx) = maker_cancel_tx.as_ref() {
                        log("[MAKER] retrying shutdown CANCEL_ALL".into());
                        let _ = tx.send(live::maker_worker::MakerCancelCmd::CancelAll { reason: "shutdown_drain" });
                    }
                }
                // Keep the regular event loop alive so fills and late POSTs are processed.
                if shutdown_ack && maker_mgr.borrow().quotes.is_empty() && !maker_mgr.borrow().risk_blocked() {
                    log("[MAKER] shutdown cancellation acknowledged and quotes drained".into());
                    break;
                }
                if stopping.is_some_and(|t| t.elapsed() >= Duration::from_secs(20)) {
                    log("[MAKER] CRITICAL shutdown unresolved, retain dirty journals and reconcile both venues".into());
                    break;
                }
            }
        }
        if let Some(al) = alerts.borrow().as_ref() { al.n.drain(5.0); }
    });
}
