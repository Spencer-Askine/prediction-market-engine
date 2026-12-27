//! Config: same config.json the Python trader reads. Engine keys default to sim.DEFAULTS; venue blocks to the
//! client DEFAULTS. Unknown keys are ignored. leg caps are clamped to the top-level leg_cap_usd (run.clamp_leg_caps).
use serde::Deserialize;
use std::collections::HashMap;

fn d_latency() -> f64 { 500.0 }
fn d_max_wait() -> f64 { 2000.0 }
fn d_chase() -> f64 { 10.0 }
fn d_one() -> f64 { 1.0 }
fn d_leg_cap() -> f64 { 10.0 }
fn d_bp() -> f64 { 50.0 }
fn d_min_edge() -> f64 { 0.01 }
fn d_over5() -> f64 { 0.05 }
fn d_cutoff() -> f64 { 5.0 }
fn d_penalty() -> f64 { 0.05 }
fn d_60() -> f64 { 60.0 }
fn d_5() -> f64 { 5.0 }
fn d_net() -> String { "net".into() }
fn d_paper() -> String { "paper".into() }
fn d_settle() -> HashMap<String, f64> { [("kalshi".to_string(), 5.0), ("pm".to_string(), 20.0)].into_iter().collect() }
fn d_cats() -> Vec<String> { vec!["crypto".into()] }
fn d_venues() -> Vec<String> { vec!["kalshi".into(), "pm".into()] }
fn d_thin() -> String { "thin".into() }
fn d_sequential() -> String { "sequential".into() }
fn d_model() -> String { "model".into() }
fn d_seen() -> String { "seen".into() }
fn d_leg1() -> String { "leg1".into() }
fn d_3() -> f64 { 3.0 }
fn d_3u() -> u32 { 3 }
fn d_4() -> f64 { 4.0 }
fn d_trig() -> Vec<String> { vec!["leg1_miss".into(), "hedge_miss".into(), "unwind".into()] }
fn d_250() -> f64 { 250.0 }
fn d_300() -> f64 { 300.0 }
fn d_2000() -> f64 { 2000.0 }
fn d_40() -> f64 { 40.0 }
fn d_10() -> f64 { 10.0 }
fn d_002() -> f64 { 0.02 }
fn d_15() -> f64 { 15.0 }
fn d_true() -> bool { true }

#[derive(Clone, Debug, Deserialize)]
pub struct EngineCfg {
    #[serde(default = "d_latency")] pub latency_ms: f64,
    #[serde(default = "d_max_wait")] pub max_wait_ms: f64,
    #[serde(default = "d_chase")] pub chase_s: f64,
    #[serde(default = "d_one")] pub attempt_interval_s: f64,
    #[serde(default = "d_leg_cap")] pub leg_cap_usd: f64,
    #[serde(default = "d_bp")] pub bp_kalshi: f64,
    #[serde(default = "d_bp")] pub bp_pm: f64,
    #[serde(default = "d_min_edge")] pub min_edge: f64,
    /// Optional cap on entry edge (e.g. 0.05 skips >5% phantom spikes during sudden price moves). None = no cap.
    #[serde(default)] pub max_edge: Option<f64>,
    /// Optional tail-price bounds: skip entries when either leg price is outside [entry_min_px, entry_max_px].
    #[serde(default)] pub entry_min_px: Option<f64>,
    #[serde(default)] pub entry_max_px: Option<f64>,
    #[serde(default = "d_over5")] pub over5_edge: f64,
    #[serde(default = "d_cutoff")] pub entry_cutoff_min: f64,
    /// Optional shorter entry cutoff (minutes before settle) for native 15-minute crypto markets (`|updown15m`). None = use entry_cutoff_min.
    #[serde(default)] pub entry_cutoff_min_15m: Option<f64>,
    #[serde(default = "d_one")] pub unwind_cap_usd: f64,
    #[serde(default = "d_penalty")] pub unwind_fallback_penalty: f64,
    #[serde(default = "d_60")] pub opp_quote_max_age_s: f64,
    #[serde(default = "d_5")] pub daily_loss_limit_usd: f64,
    #[serde(default = "d_net")] pub daily_loss_basis: String,
    #[serde(default = "d_paper")] pub mode: String,
    #[serde(default = "d_one")] pub size_haircut: f64,
    #[serde(default = "d_settle")] pub settle_buffer_min: HashMap<String, f64>,
    #[serde(default = "d_cats")] pub categories: Vec<String>,
    #[serde(default = "d_venues")] pub venues: Vec<String>,
    #[serde(default = "d_thin")] pub leg1_order: String,
    /// "sequential" (default: Kalshi leg, then the PM hedge after its reply), "concurrent" (live: both legs sent together),
    /// "pm_sequential" (live: PM US IOC first, wait for fill, then Kalshi IOC immediately if PM filled; if PM misses, Kalshi is never sent),
    /// "adaptive" (live: "concurrent" when PM top size >= adaptive_pm_depth_mult * qty and edge >= adaptive_min_edge, else "pm_sequential"),
    /// or "leader_lagger" (live: hit Kalshi FOK first when PM moved more recently and PM depth >= leader_lagger_pm_depth_mult * qty, else "pm_sequential")
    #[serde(default = "d_sequential")] pub leg_dispatch: String,
    #[serde(default = "d_10")] pub adaptive_pm_depth_mult: f64,
    #[serde(default = "d_002")] pub adaptive_min_edge: f64,
    /// Optional slippage cap (cents) above the signal PM ask for pm_sequential leg-1 IOC (0.0 = signal ask only; still <= break_even_limit). None = break_even_limit.
    #[serde(default)] pub pm_seq_max_slip_c: Option<f64>,
    /// Minimum PM top-of-book depth multiplier relative to order qty before leader_lagger sends Kalshi FOK first (default 2.0).
    #[serde(default = "d_two")] pub leader_lagger_pm_depth_mult: f64,
    /// skip entries when the PM US top of book is older than this many ms (live feed); None = off
    #[serde(default)] pub pm_max_quote_age_ms: Option<f64>,
    /// live: read PM US market metadata and the balance off the hot path when a slug is subscribed; kept until refreshed
    #[serde(default)] pub pm_prewarm: bool,
    /// Native 15-minute crypto Up/Down pairs (KX{COIN}15M <-> cpc*-updown-15m-*); off by default
    #[serde(default)] pub crypto_15m: bool,
    /// Lowercase coin codes excluded from 15-minute crypto seeding and lifecycle (e.g. ["hype"]).
    #[serde(default)] pub crypto_15m_exclude: Vec<String>,
    /// Seconds before a 15-minute rollover to pre-seed/pre-warm the upcoming window and keep the expiring window subscribed (0 = legacy behavior, max 300).
    #[serde(default)] pub crypto_15m_prewarm_rollover_s: u32,
    /// When true (default), crypto_15m excludes non-15m matches; set false to run 15m alongside hourly crypto or sports.
    #[serde(default = "d_true")] pub crypto_15m_only: bool,
    /// Fix 2 (off by default): skip entries when PM quote age > pm_entry_max_age_ms OR PM top-of-book size < order qty
    #[serde(default)] pub pm_entry_gate: bool,
    #[serde(default = "d_2000")] pub pm_entry_max_age_ms: f64,
    /// Minimum PM top-of-book depth multiplier relative to order qty when pm_entry_gate is enabled (default 1.0).
    #[serde(default = "d_one")] pub pm_entry_min_depth_mult: f64,
    /// Tier 2 (off by default): when chasing with live_hedge_price == "limit", skip blind resends when live ask > limit2
    #[serde(default)] pub live_hedge_skip_moved: bool,
    /// When true (default false) and live_hedge_price == "limit", allow leg-2 chase to pay up to estimated unwind loss minus 0.5c buffer instead of unwinding at a larger loss (still clamped to leg_cap_usd and unwind_cap_usd)
    #[serde(default)] pub live_hedge_vs_unwind: bool,
    /// When configured, a hedge above break-even requires a recent live exit quote.
    #[serde(default)] pub hedge_exit_quote_max_age_ms: Option<u32>,
    /// When true (default false), live_exit starts step 1 at the live bid (rf) instead of rf - 0.01, then steps down by 1c per step.
    #[serde(default)] pub unwind_start_at_bid: bool,
    /// When configured with live_hedge_skip_moved, unwind early if the hedge book remains past eff_lim for this many seconds after leg-1 fill.
    #[serde(default)] pub hedge_early_unwind_s: Option<f64>,
    /// Optional shorter retry interval (seconds) for live leg-2 hedge chases (pairs with VenueCfg::exit_orders_per_s). None = attempt_interval_s.
    #[serde(default)] pub hedge_interval_s: Option<f64>,
    #[serde(default)] pub execution_diagnostics: bool,
    /// When false (default in main.rs when background k-prewarm runs), on_row() never makes blocking Kalshi prewarm GETs
    #[serde(default = "d_true")] pub kalshi_inline_prewarm: bool,
    #[serde(default)] pub leg1_tol_c: f64,
    #[serde(default = "d_one")] pub depth_mult: f64,
    #[serde(default)] pub max_leg_age_s: Option<f64>,
    #[serde(default)] pub fill_on_flip: bool,
    #[serde(default)] pub book_fill: bool,
    #[serde(default = "d_model")] pub live_timing: String,
    #[serde(default = "d_seen")] pub live_hedge_price: String,
    #[serde(default)] pub chase_s_live: Option<f64>,
    #[serde(default)] pub edge_recheck_rounded: bool,
    #[serde(default = "d_leg1")] pub leg_cap_mode: String,
    #[serde(default)] pub max_open_per_market: Option<u32>,
    #[serde(default = "d_3")] pub live_max_row_age_s: f64,
    #[serde(default = "d_3u")] pub unwind_steps: u32,
    #[serde(default = "d_4")] pub unwind_max_s: f64,
    #[serde(default)] pub market_miss_cooldown_s: Option<f64>,
    #[serde(default = "d_trig")] pub cooldown_triggers: Vec<String>,
    #[serde(default)] pub kfeed_gate: bool,
    #[serde(default = "d_250")] pub kfeed_max_age_ms: f64,
    #[serde(default = "d_300")] pub kfeed_max_lag_ms: f64,
    #[serde(default = "d_one")] pub kfeed_depth_mult: f64,
    #[serde(default)] pub kalshi_real_fill: bool,
    #[serde(default = "d_40")] pub kfeed_model_send_ms: f64,
    #[serde(default = "d_15")] pub kfeed_model_oneway_ms: f64,
    #[serde(default = "d_15")] pub kfeed_model_feed_ms: f64,
    #[serde(default)] pub max_open_kalshi_positions: Option<u32>,
    #[serde(default)] pub entries_paused: bool,
    #[serde(default = "d_true")] pub full_exit_on_sublot: bool,
    #[serde(default)] pub unwind_recheck_s: Option<f64>,
}

impl Default for EngineCfg { fn default() -> Self { serde_json::from_str("{}").unwrap() } }

impl EngineCfg {
    pub fn settle_buf_min(&self, v: &str) -> f64 { self.settle_buffer_min.get(v).copied().unwrap_or(5.0) }
    pub fn trigger(&self, k: &str) -> bool { self.cooldown_triggers.iter().any(|x| x == k) }
}

fn d_orders_per_day() -> u32 { 300 }
fn d_resends() -> u32 { 0 }
fn d_reads() -> f64 { 4.0 }
fn d_timeout() -> f64 { 6.0 }
fn d_grace() -> f64 { 12.0 }
fn d_buf() -> f64 { 0.5 }
fn d_until() -> String { "2027-01-01".into() }
fn d_theta() -> f64 { 0.0695 }
fn d_rebate() -> f64 { 0.70 }

/// One venue client's limits (kalshi / pm_us blocks).
#[derive(Clone, Debug, Deserialize)]
pub struct VenueCfg {
    #[serde(default)] pub live_enabled: bool,
    #[serde(default)] pub arm_file: Option<String>,
    #[serde(default)] pub arm_phrase: Option<String>,
    #[serde(default)] pub kill_file: Option<String>,
    #[serde(default)] pub state_dir: Option<String>,
    #[serde(default)] pub key_id_path: Option<String>,
    #[serde(default)] pub private_key_path: Option<String>,
    #[serde(default)] pub secret_key_path: Option<String>,
    #[serde(default = "d_leg_cap")] pub leg_cap_usd: f64,
    #[serde(default = "d_leg_cap")] pub unhedged_cap_usd: f64,
    #[serde(default = "d_leg_cap")] pub unhedged_max_s: f64,
    #[serde(default = "d_5")] pub daily_loss_limit_usd: f64,
    #[serde(default = "d_one")] pub unwind_cap_usd: f64,
    #[serde(default = "d_one")] pub orders_per_s: f64,
    /// Optional faster rate limit (clamped to <= 5.0/s) for Hedge and Unwind exits only; Entry stays capped at orders_per_s <= 1.0/s.
    #[serde(default)] pub exit_orders_per_s: Option<f64>,
    /// When true (default false), post-reply journal cleanup skips fsync (atomic rename only). Pre-send journals always fsync.
    #[serde(default)] pub fast_post_save: bool,
    #[serde(default = "d_orders_per_day")] pub max_orders_per_day: u32,
    /// New positions cannot consume these last daily order slots.
    #[serde(default)] pub exit_order_reserve: u32,
    #[serde(default = "d_3u")] pub collar_ticks: u32,
    #[serde(default = "d_60")] pub max_bbo_age_s: f64,
    #[serde(default = "d_true")] pub require_bbo: bool,
    #[serde(default = "d_until")] pub live_until: String,
    #[serde(default)] pub resume_after_live_until: bool,
    #[serde(default = "d_resends")] pub max_resends: u32,
    #[serde(default = "d_resends")] pub max_same_key_resends: u32,
    #[serde(default = "d_reads")] pub reads_per_s: f64,
    #[serde(default = "d_timeout")] pub http_timeout_s: f64,
    #[serde(default = "d_grace")] pub exit_grace_s: f64,
    #[serde(default = "d_buf")] pub bp_buffer_usd: f64,
    #[serde(default)] pub presend_cache_keep: bool,
    #[serde(default)] pub local_balance: bool,
    #[serde(default)] pub max_queue_wait_ms: Option<f64>,
    #[serde(default = "d_theta")] pub theta: f64,
    #[serde(default)] pub theta_post: Option<f64>,
    #[serde(default = "d_rebate")] pub rebate: f64,
    #[serde(default = "d_until")] pub rebate_until: String,
    #[serde(default)] pub post_promo_fee_confirmed: bool,
    #[serde(default)] pub shard_by_category: HashMap<String, i64>,
}
impl Default for VenueCfg { fn default() -> Self { serde_json::from_str("{}").unwrap() } }

impl VenueCfg {
    pub fn entry_slots_exhausted(&self, used: u32) -> bool {
        used >= self.max_orders_per_day.saturating_sub(self.exit_order_reserve)
    }
}

fn d_maker_min_edge() -> f64 { 0.025 }
fn d_maker_max_order() -> f64 { 2.0 }
fn d_maker_max_orders() -> usize { 3 }
fn d_maker_max_open() -> f64 { 6.0 }
fn d_maker_k_depth() -> f64 { 2.0 }
fn d_maker_cancel_s() -> f64 { 180.0 }

/// Phase 2B Maker-Taker config (passive PM US post_only GTD/GTC -> instant Kalshi FOK hedge).
/// Disabled and dry_run=true by default so existing configs and tests are untouched.
#[derive(Clone, Debug, Deserialize)]
pub struct MakerCfg {
    #[serde(default)] pub enabled: bool,
    #[serde(default = "d_true")] pub dry_run: bool,
    #[serde(default = "d_true")] pub exclude_15m: bool,
    #[serde(default = "d_maker_min_edge")] pub min_edge_pct: f64,
    #[serde(default = "d_maker_max_order")] pub max_order_usd: f64,
    #[serde(default = "d_maker_max_orders")] pub max_open_orders: usize,
    #[serde(default = "d_maker_max_open")] pub max_open_usd: f64,
    #[serde(default = "d_maker_k_depth")] pub min_kalshi_depth_mult: f64,
    #[serde(default = "d_maker_cancel_s")] pub cancel_before_expiry_s: f64,
}
impl Default for MakerCfg { fn default() -> Self { serde_json::from_str("{}").unwrap() } }

#[derive(Clone, Debug, Deserialize)]
pub struct FullCfg {
    #[serde(flatten)] pub engine: EngineCfg,
    #[serde(default)] pub kalshi: VenueCfg,
    #[serde(default)] pub pm_us: VenueCfg,
    #[serde(default)] pub kalshi_exec: Option<String>,
    #[serde(default = "d_true")] pub feed_gate: bool,
    #[serde(default = "d_grace")] pub kill_grace_s: f64,
    #[serde(default)] pub kfeed_enabled: bool,
    #[serde(default = "d_300f")] pub kfeed_max_tickers: f64,
    /// Kalshi WS connections, each up to kfeed_max_tickers tickers (a second one only opens when more than that are matched)
    #[serde(default = "d_two")] pub kfeed_connections: f64,
    #[serde(default)] pub prefilter: Option<String>,
    #[serde(default)] pub maker: MakerCfg,
}
fn d_300f() -> f64 { 300.0 }
fn d_two() -> f64 { 2.0 }

impl FullCfg {
    pub fn from_json(s: &str) -> Result<FullCfg, String> {
        let mut c: FullCfg = serde_json::from_str(s).map_err(|e| e.to_string())?;
        c.clamp();
        if c.engine.mode != "paper" && c.engine.daily_loss_basis != "gross" { c.engine.daily_loss_basis = "gross".into(); }
        if c.engine.daily_loss_basis != "gross" && c.engine.daily_loss_basis != "net" { return Err("daily_loss_basis must be 'gross' or 'net'".into()); }
        Ok(c)
    }
    /// run.clamp_leg_caps: venue leg caps never above the top-level one.
    pub fn clamp(&mut self) {
        let top = self.engine.leg_cap_usd;
        self.kalshi.leg_cap_usd = self.kalshi.leg_cap_usd.min(top);
        self.pm_us.leg_cap_usd = self.pm_us.leg_cap_usd.min(top);
        self.maker.max_order_usd = self.maker.max_order_usd.min(top);
    }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn loads_operator_config() {
        let s = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/spec-py-snapshot/config.json")).unwrap();
        let c = FullCfg::from_json(&s).unwrap();
        assert_eq!(c.engine.leg_cap_usd, 2.0);
        assert_eq!(c.kalshi.leg_cap_usd, 2.0);
        assert_eq!(c.pm_us.leg_cap_usd, 2.0);
        assert_eq!(c.engine.unwind_cap_usd, 1.0);
        assert_eq!(c.engine.daily_loss_limit_usd, 5.0);
        assert_eq!(c.kalshi.unhedged_cap_usd, 10.0);
        assert_eq!(c.kalshi.unhedged_max_s, 10.0);
        assert_eq!(c.kalshi.max_orders_per_day, 300);
        assert_eq!(c.pm_us.max_orders_per_day, 300);
        assert_eq!(c.kalshi.orders_per_s, 1.0);
        assert_eq!(c.pm_us.max_same_key_resends, 0);
        assert_eq!(c.kalshi.max_resends, 0);
        assert_eq!(c.engine.max_open_per_market, Some(3));
        assert_eq!(c.engine.market_miss_cooldown_s, Some(5.0));
        assert!(c.engine.trigger("leg1_miss") && c.engine.trigger("hedge_miss") && c.engine.trigger("unwind"));
        assert_eq!(c.engine.live_max_row_age_s, 3.0);
        assert_eq!(c.engine.kfeed_max_age_ms, 250.0);
        assert_eq!(c.engine.chase_s_live, Some(8.0));
        assert_eq!(c.kill_grace_s, 12.0);
        assert!(c.feed_gate && c.engine.edge_recheck_rounded);
        assert_eq!(c.engine.leg_cap_mode, "both_at_limit");
        assert_eq!(c.kalshi.reads_per_s, 10.0);
        assert_eq!(c.kalshi.max_queue_wait_ms, Some(200.0));
        assert_eq!(c.engine.min_edge, 0.01);
    }
    #[test]
    fn venue_cap_clamped_down() {
        let c = FullCfg::from_json(r#"{"leg_cap_usd": 2, "kalshi": {"leg_cap_usd": 10}, "pm_us": {}}"#).unwrap();
        assert_eq!(c.kalshi.leg_cap_usd, 2.0);
        assert_eq!(c.pm_us.leg_cap_usd, 2.0);
    }
    #[test]
    fn non_paper_forces_gross() {
        let c = FullCfg::from_json(r#"{"mode": "live", "daily_loss_basis": "net"}"#).unwrap();
        assert_eq!(c.engine.daily_loss_basis, "gross");
    }
}

#[test]
fn v112_config() {
    let cfg = FullCfg::from_json(r#"{"pm_us":{"exit_order_reserve":20},"hedge_exit_quote_max_age_ms":250,"execution_diagnostics":true}"#).unwrap();
    assert_eq!(cfg.pm_us.exit_order_reserve, 20);
    assert_eq!(cfg.kalshi.exit_order_reserve, 0);
    assert_eq!(cfg.engine.hedge_exit_quote_max_age_ms, Some(250));
    assert!(cfg.engine.execution_diagnostics);
}

#[test]
fn v12_config() {
    let def = FullCfg::from_json("{}").unwrap();
    assert_eq!(def.engine.pm_seq_max_slip_c, None);
    assert_eq!(def.engine.leader_lagger_pm_depth_mult, 2.0);
    assert!(!def.engine.unwind_start_at_bid);
    assert_eq!(def.engine.hedge_early_unwind_s, None);
    assert_eq!(def.engine.crypto_15m_prewarm_rollover_s, 0);
    assert!(def.engine.crypto_15m_only);
    let cfg = FullCfg::from_json(r#"{"leg_dispatch":"leader_lagger","pm_seq_max_slip_c":0.0,"leader_lagger_pm_depth_mult":3.0,"unwind_start_at_bid":true,"hedge_early_unwind_s":0.8,"crypto_15m_prewarm_rollover_s":120}"#).unwrap();
    assert_eq!(cfg.engine.leg_dispatch, "leader_lagger");
    assert_eq!(cfg.engine.pm_seq_max_slip_c, Some(0.0));
    assert_eq!(cfg.engine.leader_lagger_pm_depth_mult, 3.0);
    assert!(cfg.engine.unwind_start_at_bid);
    assert_eq!(cfg.engine.hedge_early_unwind_s, Some(0.8));
    assert_eq!(cfg.engine.crypto_15m_prewarm_rollover_s, 120);
    let p2 = FullCfg::from_json(r#"{"hedge_interval_s":0.25,"kalshi":{"exit_orders_per_s":4.0,"fast_post_save":true},"pm_us":{"exit_orders_per_s":4.0,"fast_post_save":true}}"#).unwrap();
    assert_eq!(p2.engine.hedge_interval_s, Some(0.25));
    assert_eq!(p2.kalshi.exit_orders_per_s, Some(4.0));
    assert!(p2.kalshi.fast_post_save && p2.pm_us.fast_post_save);
}

#[test]
fn phase2b_maker_config() {
    let def = FullCfg::from_json("{}").unwrap();
    assert!(!def.maker.enabled);
    assert!(def.maker.dry_run);
    assert!(def.maker.exclude_15m);
    assert_eq!(def.maker.min_edge_pct, 0.025);
    assert_eq!(def.maker.max_order_usd, 2.0);
    assert_eq!(def.maker.max_open_orders, 3);
    assert_eq!(def.maker.max_open_usd, 6.0);
    assert_eq!(def.maker.min_kalshi_depth_mult, 2.0);
    assert_eq!(def.maker.cancel_before_expiry_s, 180.0);
    let clamped = FullCfg::from_json(r#"{"leg_cap_usd": 1.5, "maker": {"enabled": true, "dry_run": false, "max_order_usd": 5.0}}"#).unwrap();
    assert!(clamped.maker.enabled && !clamped.maker.dry_run);
    assert_eq!(clamped.maker.max_order_usd, 1.5);
}

#[test]
fn r23_maker_limits_and_unhedged_cap_30_parse_without_clamp() {
    let c = FullCfg::from_json(r#"{"leg_cap_usd": 2.0, "crypto_15m_exclude": ["hype", "zec", "doge"],
        "maker": {"enabled": true, "dry_run": false, "max_order_usd": 2.0, "max_open_orders": 15, "max_open_usd": 30.0},
        "kalshi": {"unhedged_cap_usd": 30.0}, "pm_us": {"unhedged_cap_usd": 30.0}}"#).unwrap();
    assert_eq!(c.maker.max_open_orders, 15);
    assert_eq!(c.maker.max_open_usd, 30.0);
    assert_eq!(c.maker.max_order_usd, 2.0);
    // unhedged_cap_usd lives in the kalshi / pm_us venue blocks and is purely config-driven (no clamp in config.rs).
    assert_eq!(c.kalshi.unhedged_cap_usd, 30.0);
    assert_eq!(c.pm_us.unhedged_cap_usd, 30.0);
    assert_eq!(c.engine.crypto_15m_exclude, vec!["hype".to_string(), "zec".to_string(), "doge".to_string()]);
    // The hard ceilings are applied by MakerManager::new.
    let m = crate::maker::MakerManager::new(c.maker.clone(), 100);
    assert_eq!(m.cfg.max_open_orders, 15);
    assert_eq!(m.cfg.max_open_usd, 30.0);
    let over = FullCfg::from_json(r#"{"maker": {"max_open_orders": 20, "max_open_usd": 50.0}}"#).unwrap();
    let m = crate::maker::MakerManager::new(over.maker.clone(), 100);
    assert_eq!(m.cfg.max_open_orders, crate::maker::HARD_MAX_OPEN_ORDERS);
    assert_eq!(m.cfg.max_open_usd, crate::maker::HARD_MAX_OPEN_USD);
}
