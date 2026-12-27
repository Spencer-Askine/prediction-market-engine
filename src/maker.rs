//! Phase 2B Maker-Taker quote manager (passive PM US post_only GTD/GTC -> instant Kalshi FOK hedge).
//! Pure state machine: takes live Kalshi/PM BBO snapshots and PM private WebSocket order events,
//! and emits MakerAction commands (PostOrder, CancelOrder, CancelAll, HedgeFill, UnwindSublot)
//! without blocking the single-threaded Tokio event loop.
use crate::config::MakerCfg;
use crate::fees::{kalshi_fee, kalshi_max_fee};
use crate::feeds::PmOrderEvt;
use crate::pyfmt::round;
use crate::tm::Ts;
use std::collections::BTreeMap;

/// Hard monetary ceilings enforced even if config requests more ($2.00/leg unchanged; r23 raises the open-quote
/// ceilings to 15 orders / $30.00 open, paired with unhedged_cap_usd 30.00 in the live config).
pub const HARD_MAX_ORDER_USD: f64 = 2.0;
pub const HARD_MAX_OPEN_USD: f64 = 30.0;
pub const HARD_MAX_OPEN_ORDERS: usize = 15;
pub const MAX_CANCEL_RETRIES: u8 = 3;

/// Freshness, cooldown, and circuit-breaker guardrails.
pub const MAX_QUOTE_AGE_MS: f64 = 2000.0;
pub const UNKNOWN_TIMEOUT_MS: f64 = 30_000.0;
pub const MAX_CONSECUTIVE_NON_PO_ERRORS: u32 = 3;
pub const MAX_CONSECUTIVE_UNWINDS: u32 = 2;
pub const MAX_UNKNOWN_QUOTES: usize = 2;

pub const COOLDOWN_FILL_MS: f64 = 30_000.0;
pub const COOLDOWN_POST_ONLY_MS: f64 = 10_000.0;
pub const COOLDOWN_REJECT_MS: f64 = 60_000.0;
pub const COOLDOWN_CANCEL_MS: f64 = 25_000.0;
/// r24: a resting quote must rest this long (since its post ack) before an outbid reprice/evict may cancel it.
pub const MIN_REST_BEFORE_REPRICE_MS: f64 = 4_000.0;
/// r24: re-quote cooldown after an outbid reprice cancel lands (instead of the 25 s adverse-cancel cooldown).
pub const REPRICE_COOLDOWN_MS: f64 = 1_000.0;
/// r24: at most this many outbid reprices per market per REPRICE_WINDOW_MS; past it the quote is evicted.
pub const MAX_REPRICES_PER_WINDOW: u32 = 3;
pub const REPRICE_WINDOW_MS: f64 = 60_000.0;
/// r24: at most one outbid cancel (reprice or evict) per this gap across ALL markets, so reprice reposts stay within
/// the 1 post/s PM maker post worker budget and outbid cancels never crowd adverse (Kalshi-moved) cancels on the
/// serial PM cancel worker. A throttled outbid just holds; it is retried on a later tick.
pub const REPRICE_GLOBAL_GAP_MS: f64 = 1_000.0;
/// r17: floor for maker.min_kalshi_depth_mult (live config had 1.25).
pub const MIN_KALSHI_DEPTH_MULT_FLOOR: f64 = 2.0;
/// r21: PM US order quantity increment for maker unwinds (PM rejects orders below its 1-contract minimum).
pub const PM_UNWIND_INCREMENT: f64 = 1.0;
/// r17: maker cancel lead before settlement for non-15m (hourly/daily) strikes.
pub const HOURLY_CANCEL_BEFORE_EXPIRY_S: f64 = 360.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuoteState {
    /// POST /v2/orders dispatched to off-loop post worker; awaiting exchange order_id / ack.
    Submitting,
    /// Resting passively on PM US order book.
    Resting,
    /// Cancel sent to off-loop cancel worker; sticky until terminal WS state; still hedges racing fills!
    Canceling,
    /// Ambiguous POST outcome (timeout / 5xx / network error): blocks re-quoting on match_id and still
    /// hedges if a Private WS fill arrives for this slug; escalates to circuit breaker on timeout or count >= 2.
    Unknown,
    /// Terminal cancel/expire frame arrived without cumQuantity or any fill proof: an off-loop GET /v1/order/{id}
    /// is in flight on the cancel worker. Blocks all new risk until resolved; trips the breaker on timeout/failure.
    Verifying,
}

#[derive(Clone, Debug)]
pub struct MakerQuote {
    pub match_id: String,
    pub pm_slug: String,
    pub kalshi_ticker: String,
    /// Outcome being bought on PM US (true = Yes, false = No).
    pub pm_yes: bool,
    /// Opposite outcome to buy on Kalshi to hedge.
    pub kalshi_yes: bool,
    /// Outcome price on PM US (e.g. 0.45 for Buy Yes @0.45, or 0.45 for Buy No @0.45).
    pub pm_px: f64,
    /// YES-book price sent to POST /v2/orders (pm_px if pm_yes, else 1.0 - pm_px).
    pub pm_yes_px: f64,
    /// Target whole-contract quantity (>= 1.0), sized so BOTH PM and Kalshi hedge legs fit <= max_order_usd.
    pub qty: f64,
    /// Kalshi opposite ask seen when quoting (used for cancel-on-move).
    pub ref_kalshi_ask: f64,
    /// PM maker leg cost USD (`qty * pm_px`).
    pub pm_cost_usd: f64,
    /// Worst-case Kalshi hedge leg cost USD (`qty * worst_k + kalshi_max_fee`).
    pub k_cost_usd: f64,
    /// Worst-case leg USD notional (`max(pm_cost_usd, k_cost_usd)`).
    pub est_cost_usd: f64,
    pub idem_key: String,
    pub order_id: Option<String>,
    pub state: QuoteState,
    /// Latched true if Kalshi moved, depth dropped, expiry hit, feed went stale, or WS disconnected while Submitting.
    pub cancel_on_ack: bool,
    /// Cumulative contracts already handed off to Kalshi hedge (prevents duplicate WS/REST frames double-hedging).
    pub hedged_qty: f64,
    /// Latest cumulative filled qty seen from PM US (REST executions or Private WS).
    pub cum_filled_qty: f64,
    /// Cumulative PM outcome notional USD inferred from cumulative fill qty * avg_px (for incremental tranche pricing).
    pub cum_notional_usd: f64,
    /// PM outcome notional USD already allocated to emitted HedgeFill children.
    pub hedged_notional_usd: f64,
    /// Cumulative worst-case Kalshi hedge cost USD (price + max fee) reserved across split child hedges of this parent.
    pub reserved_k_cost_usd: f64,
    /// Wall-clock ms when an unhedged fractional residual (> 1e-6) first appeared (cleared when flat).
    pub first_unhedged_ms: Option<f64>,
    /// Monotonic sequence per quote so partial fills never reuse the same (attempt_id, m).
    pub hedge_seq: u32,
    pub cancel_retries: u8,
    pub next_cancel_retry_ms: f64,
    pub last_action_ms: f64,
    /// Wall-clock ms of the last fresh `seq_ok` Kalshi tick observed for this quote.
    pub last_kalshi_rx_ms: f64,
    pub settle_utc: Ts,
    /// r24: wall-clock ms when the quote became Resting (post ack); 0.0 until then. Gates outbid repricing.
    pub resting_since_ms: f64,
}

/// Snapshot of a single candidate pair side for passive PM quoting.
#[derive(Clone, Debug)]
pub struct PairQuoteInput {
    pub match_id: String,
    pub pm_slug: String,
    pub kalshi_ticker: String,
    pub pm_yes: bool,
    pub kalshi_yes: bool,
    /// Best ask on Kalshi for the hedge leg (kalshi_yes) and its size.
    /// r21: k_ask_size is the cumulative Kalshi ask depth up to the break-even hedge price for the quote
    /// (MakerManager::kalshi_depth_limit_px), not just the best tick. A missing / !seq_ok book or no ask is fed as
    /// k_ask = 1.0, k_ask_size = 0.0 so a resting quote cancels at once and nothing new is posted.
    pub k_ask: f64,
    pub k_ask_size: f64,
    /// Current PM US BBO for the pm_yes outcome (best bid, best ask).
    pub pm_bid: Option<f64>,
    pub pm_ask: Option<f64>,
    /// Age of Kalshi and PM book snapshots in ms (must be <= MAX_QUOTE_AGE_MS to quote).
    pub k_age_ms: f64,
    pub pm_age_ms: f64,
    pub settle_utc: Ts,
}

#[derive(Clone, Debug, PartialEq)]
pub enum MakerAction {
    PostOrder {
        match_id: String,
        slug: String,
        kalshi_ticker: String,
        pm_yes: bool,
        pm_yes_px: f64,
        qty: f64,
        expiration_time_ms: i64,
        idem_key: String,
        pm_cost_usd: f64,
        k_cost_usd: f64,
        est_cost_usd: f64,
    },
    CancelOrder {
        match_id: String,
        order_id: String,
        slug: String,
        reason: &'static str,
    },
    CancelAll {
        reason: &'static str,
    },
    /// Self-contained hedge instruction (carries pm_slug, pm_yes, and monotonic hedge_seq so fallback
    /// PM unwinds still work even after ORDER_STATE_FILLED removes the quote from self.quotes).
    HedgeFill {
        match_id: String,
        pm_slug: String,
        pm_yes: bool,
        kalshi_ticker: String,
        kalshi_yes: bool,
        fill_qty: f64,
        pm_fill_px: f64,
        max_kalshi_px: f64,
        pm_order_id: String,
        hedge_seq: u32,
    },
    UnwindSublot {
        match_id: String,
        slug: String,
        pm_yes: bool,
        qty: f64,
        pm_fill_px: f64,
        pm_order_id: String,
    },
    /// Ask the off-loop cancel worker for the authoritative order state (GET /v1/order/{id}).
    VerifyOrder {
        match_id: String,
        order_id: String,
        slug: String,
    },
    /// Real PM inventory the maker will NOT hedge (quarantined or late fill). The dispatcher books it as
    /// open unhedged exposure (same key overwrites) so the unhedged cap and the 10 s hard halt apply.
    RecordUnhedged {
        key: String,
        slug: String,
        pm_yes: bool,
        qty: f64,
        usd: f64,
        reason: String,
    },
}

/// Fill direction check for a bound maker order. Case-insensitive; accepts BID/ASK/BUY/SELL with or without the
/// ORDER_SIDE_ prefix and ORDER_INTENT_{BUY_LONG,BUY_SHORT}. A present intent is authoritative (a NO quote may be
/// reported as BUY + BUY_SHORT or as ASK); unknown spellings mismatch.
/// Maker quotes rest on the YES book: a YES quote is a v2 BID (buy YES = ORDER_INTENT_BUY_LONG), a NO quote is a v2
/// ASK (sell YES = ORDER_INTENT_SELL_LONG, equivalent to buying NO). So the YES side is BUY_LONG / SELL_SHORT and the
/// NO side is BUY_SHORT / SELL_LONG. (R10 halted live on every NO-side ASK quote, whose frames carry SELL_LONG.)
pub fn side_matches(side: Option<&str>, intent: Option<&str>, pm_yes: bool) -> bool {
    let up = |s: &str| s.trim().to_ascii_uppercase();
    let intent_yes = match intent.map(up) {
        None => None,
        Some(i) => match i.strip_prefix("ORDER_INTENT_").unwrap_or(&i) {
            "BUY_LONG" | "SELL_SHORT" => Some(true),
            "BUY_SHORT" | "SELL_LONG" => Some(false),
            _ => return false,
        },
    };
    let side_buy = match side.map(up) {
        None => None,
        Some(s) => match s.strip_prefix("ORDER_SIDE_").unwrap_or(&s) {
            "BUY" | "BID" => Some(true),
            "SELL" | "ASK" => Some(false),
            _ => return false,
        },
    };
    match (intent_yes, side_buy) {
        (Some(true), Some(false)) => false,
        (Some(y), _) => y == pm_yes,
        (None, Some(b)) => b == pm_yes,
        (None, None) => true,
    }
}

/// Compute highest whole-cent PM outcome price (0.10..=0.90) that achieves >= min_edge_pct
/// after the Kalshi taker fee as charged (PM US maker fee = 0.0).
/// r24: uses the true per-contract kalshi_fee (ceil to $0.0001, same as maker_pair_edge and max_kalshi_px_for)
/// instead of kalshi_max_fee (ceil to the whole cent). The whole-cent fee followed by the whole-cent floor of the
/// bid double-rounded the price down (a hidden extra 1c at most strikes). kalshi_max_fee is still used for
/// worst-case Kalshi leg sizing / buying-power reservation (k_cost_usd).
/// edge = (1 - (p + k + fk)) / (p + k + fk) >= min_edge_pct
/// => p <= 1 / (1 + min_edge_pct) - k - fk
pub fn target_pm_maker_px(k_ask: f64, min_edge_pct: f64) -> Option<f64> {
    if !(0.01..=0.98).contains(&k_ask) || !k_ask.is_finite() || min_edge_pct < 0.0 {
        return None;
    }
    let fk = kalshi_fee(1.0, k_ask);
    let max_total = 1.0 / (1.0 + min_edge_pct);
    let raw = max_total - k_ask - fk;
    let floored = ((raw * 100.0) + 1e-9).floor() / 100.0;
    let p = round(floored, 2);
    if (0.10..=0.90).contains(&p) { Some(p) } else { None }
}

/// Highest whole-cent Kalshi hedge price that stays <= break-even ($1.00) including Kalshi fee
/// evaluated at the actual max_kalshi_px (floored to whole cents so rounding never produces negative edge).
pub fn max_kalshi_px_for(pm_fill_px: f64, ref_k_ask: f64) -> f64 {
    let f_est = kalshi_fee(1.0, ref_k_ask.clamp(0.01, 0.99));
    let mut k = (((1.0 - pm_fill_px - f_est) * 100.0) + 1e-9).floor() / 100.0;
    k = round(k.clamp(0.01, 0.99), 2);
    while k > 0.01 && pm_fill_px + k + kalshi_fee(1.0, k) > 1.0 + 1e-9 {
        k = round(k - 0.01, 2);
    }
    k
}

/// Net edge for a passive PM maker fill (0% PM maker fee) + Kalshi taker hedge.
/// r17: merge HedgeFill actions that share a pm_order_id, keeping first-seen order.
pub fn coalesce_hedge_fills(acts: Vec<MakerAction>) -> Vec<MakerAction> {
    let mut out: Vec<MakerAction> = Vec::with_capacity(acts.len());
    for a in acts {
        let MakerAction::HedgeFill { pm_order_id, fill_qty, pm_fill_px, max_kalshi_px, hedge_seq, .. } = &a else { out.push(a); continue; };
        let pos = out.iter().position(|o| matches!(o, MakerAction::HedgeFill { pm_order_id: id, .. } if id == pm_order_id));
        match pos {
            Some(i) => {
                if let MakerAction::HedgeFill { fill_qty: q0, pm_fill_px: p0, max_kalshi_px: m0, hedge_seq: s0, .. } = &mut out[i] {
                    let tq = *q0 + *fill_qty;
                    if tq > 0.0 { *p0 = (*p0 * *q0 + *pm_fill_px * *fill_qty) / tq; }
                    *q0 = tq;
                    *m0 = m0.min(*max_kalshi_px);
                    *s0 = (*s0).max(*hedge_seq);
                }
            }
            None => out.push(a),
        }
    }
    out
}

/// r24: Maker entry price: penny-improve the PM best bid up to target; on a 1-tick PM spread (bid + 1c would touch
/// the ask) join the best bid instead. Shared by entry, outbid repricing, and the Kalshi depth limit so all three
/// price the same quote. Callers still enforce quote_px < pm_ask, quote_px >= pm_bid, the 0.10..=0.90 collar, and
/// min_edge_pct (joining at pm_bid is only reached when target >= pm_ask > pm_bid, so quote_px <= target holds).
#[inline]
pub fn entry_quote_px(target_px: f64, pm_bid: f64, pm_ask: Option<f64>) -> f64 {
    let px = round(target_px.min(pm_bid + 0.01), 2);
    match pm_ask { Some(a) if px >= a - 1e-9 => round(pm_bid, 2), _ => px }
}

/// r24: what to do with a Resting quote given the current PM BBO.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum OutbidDecision {
    /// Not outbid, PM book stale, or still inside the minimum rest window.
    Hold,
    /// Outbid, and stepping up to new_px (<= pm_bid + 1c, < pm_ask) still clears min_edge_pct: cancel and re-quote
    /// after REPRICE_COOLDOWN_MS.
    Reprice { new_px: f64 },
    /// Outbid and cannot profitably get back to the top (or the reprice budget is spent): cancel to free the slot.
    Evict,
}

/// r24: outbid check for a Resting quote at outcome price q_px that has rested rest_ms.
/// Strictly outbid means PM best bid > q_px (our own quote at the top shows as pm_bid == q_px, never outbid).
#[allow(clippy::too_many_arguments)]
pub fn outbid_decision(
    q_px: f64,
    rest_ms: f64,
    pm_bid: Option<f64>,
    pm_ask: Option<f64>,
    pm_age_ms: f64,
    k_ask: f64,
    min_edge_pct: f64,
    reprices_in_window: u32,
) -> OutbidDecision {
    let Some(bid) = pm_bid else { return OutbidDecision::Hold };
    if !(bid > q_px + 1e-9) || !(rest_ms >= MIN_REST_BEFORE_REPRICE_MS) || !(pm_age_ms <= MAX_QUOTE_AGE_MS) {
        return OutbidDecision::Hold;
    }
    if reprices_in_window >= MAX_REPRICES_PER_WINDOW {
        return OutbidDecision::Evict;
    }
    let Some(ask) = pm_ask else { return OutbidDecision::Evict };
    let Some(target) = target_pm_maker_px(k_ask, min_edge_pct) else { return OutbidDecision::Evict };
    let new_px = entry_quote_px(target, bid, Some(ask));
    let ok = new_px + 1e-9 >= bid
        && new_px < ask - 1e-9
        && (0.10..=0.90).contains(&new_px)
        && maker_pair_edge(new_px, k_ask) >= min_edge_pct - 1e-9;
    if ok { OutbidDecision::Reprice { new_px } } else { OutbidDecision::Evict }
}

pub fn maker_pair_edge(pm_px: f64, k_ask: f64) -> f64 {
    let cost = pm_px + k_ask + kalshi_fee(1.0, k_ask);
    if cost <= 0.0 { return -1.0; }
    (1.0 - cost) / cost
}

pub struct MakerManager {
    pub cfg: MakerCfg,
    pub private_ws_connected: bool,
    pub paused: bool,
    /// Latched sticky circuit-breaker reason (never auto-cleared by feed-gate recovery).
    pub circuit_broken_why: Option<String>,
    /// Daily maker post counter & ceiling (live mode additionally enforces shared PmClient orders_today).
    pub posts_today: u32,
    pub max_posts_per_day: u32,
    /// Active quotes keyed by match_id (enforces strictly <= 1 resting quote per market).
    pub quotes: BTreeMap<String, MakerQuote>,
    /// Index order_id -> match_id for O(log n) private WS lookups.
    pub by_order_id: BTreeMap<String, String>,
    /// Index idem_key -> match_id while order_id is pending or Unknown.
    pub by_idem: BTreeMap<String, String>,
    /// r17: Some while a buffered Private WS batch is being applied; HedgeFill actions are held here.
    batch_held: Option<Vec<MakerAction>>,
    /// Unbound WS events buffered by venue order_id until authoritative on_post_ack binds them.
    pub pending_evts: BTreeMap<String, Vec<(f64, PmOrderEvt)>>,
    bindings: BTreeMap<String, String>,
    terminal_totals: BTreeMap<String, f64>,
    /// Tombstone metadata per terminal order: (slug, pm_yes, pm_px, cum at terminal) for late-fill accounting.
    terminal_meta: BTreeMap<String, (String, bool, f64, f64)>,
    pub settled_intents: Vec<(String, String)>,
    pub unwind_spent: BTreeMap<String, f64>,
    /// Terminal venue order IDs (tombstones) so delayed frames never rebind or double-process.
    pub terminal_orders: std::collections::BTreeSet<String>,
    /// Per-market cooldown deadline (monotonic ms) after fill, reject, or cancel.
    pub cooldown_until_ms: BTreeMap<String, f64>,
    pub consecutive_non_po_errors: u32,
    pub consecutive_unwinds: u32,
    pub stats_posted: u64,
    pub stats_canceled: u64,
    pub stats_hedged_fills: u64,
    pub stats_post_only_rejects: u64,
    pub stats_orphan_cancels: u64,
    /// r24 diagnostics (STATUS log only): ticks where the target bid was strictly below PM best bid (skip), and
    /// outbid reprice / evict cancels.
    pub stats_skip_below_pm_bid: u64,
    pub stats_outbid_reprice: u64,
    pub stats_outbid_evict: u64,
    /// r24: match_ids whose in-flight cancel is an outbid reprice (terminal cancel uses REPRICE_COOLDOWN_MS).
    pub reprice_pending: std::collections::BTreeSet<String>,
    /// r24: per-market outbid reprice budget (window start ms, count).
    pub reprice_log: BTreeMap<String, (f64, u32)>,
    /// r24: wall-clock ms of the last outbid cancel (reprice or evict, any market), for REPRICE_GLOBAL_GAP_MS.
    pub last_reprice_ms: f64,
}

impl MakerManager {
    pub fn new(mut cfg: MakerCfg, max_posts_per_day: u32) -> Self {
        cfg.max_order_usd = cfg.max_order_usd.clamp(0.10, HARD_MAX_ORDER_USD);
        cfg.max_open_usd = cfg.max_open_usd.clamp(cfg.max_order_usd, HARD_MAX_OPEN_USD);
        cfg.max_open_orders = cfg.max_open_orders.clamp(1, HARD_MAX_OPEN_ORDERS);
        MakerManager {
            cfg,
            private_ws_connected: false,
            paused: false,
            circuit_broken_why: None,
            posts_today: 0,
            max_posts_per_day,
            quotes: BTreeMap::new(),
            by_order_id: BTreeMap::new(),
            batch_held: None,
            by_idem: BTreeMap::new(),
            pending_evts: BTreeMap::new(),
            bindings: BTreeMap::new(),
            terminal_totals: BTreeMap::new(),
            terminal_meta: BTreeMap::new(),
            unwind_spent: BTreeMap::new(),
            settled_intents: Vec::new(),
            terminal_orders: std::collections::BTreeSet::new(),
            cooldown_until_ms: BTreeMap::new(),
            consecutive_non_po_errors: 0,
            consecutive_unwinds: 0,
            stats_posted: 0,
            stats_canceled: 0,
            stats_hedged_fills: 0,
            stats_post_only_rejects: 0,
            stats_orphan_cancels: 0,
            stats_skip_below_pm_bid: 0,
            stats_outbid_reprice: 0,
            stats_outbid_evict: 0,
            reprice_pending: std::collections::BTreeSet::new(),
            reprice_log: BTreeMap::new(),
            last_reprice_ms: f64::NEG_INFINITY,
        }
    }

    pub fn reset_daily(&mut self) {
        self.posts_today = 0;
    }

    /// Total worst-leg USD locked across all active quotes (including Submitting, Canceling, Unknown).
    pub fn open_usd(&self) -> f64 {
        self.quotes.values().map(|q| q.est_cost_usd).sum()
    }

    /// Total PM maker leg USD locked across all active quotes.
    pub fn open_pm_usd(&self) -> f64 {
        self.quotes.values().map(|q| q.pm_cost_usd).sum()
    }

    /// Total worst-case Kalshi hedge leg USD locked across all active quotes.
    pub fn open_k_usd(&self) -> f64 {
        self.quotes.values().map(|q| q.k_cost_usd).sum()
    }

    fn set_cooldown(&mut self, match_id: &str, until_ms: f64) {
        let entry = self.cooldown_until_ms.entry(match_id.to_string()).or_insert(0.0);
        if until_ms > *entry {
            *entry = until_ms;
        }
    }

    /// Latch a sticky maker circuit breaker: pauses quoting permanently for this run, cancels all
    /// active quotes, and emits CancelAll. Idempotent once already tripped.
    pub fn trip_circuit_breaker(&mut self, now_ms: f64, why: String) -> Vec<MakerAction> {
        if self.circuit_broken_why.is_some() {
            return vec![];
        }
        self.circuit_broken_why = Some(why);
        self.paused = true;
        // r24: CancelAll goes FIRST (one HTTP call on the cancel worker) so the emergency mass-cancel is not queued
        // behind N serial per-order cancels. The per-order cancels still follow (quotes are marked Canceling and
        // they act as the fallback if CancelAll fails).
        let mut actions = vec![MakerAction::CancelAll { reason: "circuit_breaker" }];
        actions.extend(self.cancel_all(now_ms, "circuit_breaker"));
        actions
    }

    /// Roll back a Submitting quote that was skipped locally before hitting the wire (e.g. taker
    /// overlap, unwarmed ticker, buying-power pre-check) without burning daily posts or error counts.
    /// Clamp a Kalshi maker-hedge BUY limit to the live Kalshi BBO collar so an
    /// improvement in Kalshi's ask (moving > collar_ticks in our favor) never
    /// triggers a local CollarError that throws away a profitable hedge.
    #[inline]
    pub fn clamp_kalshi_hedge_px(
        max_kalshi_px: f64,
        kalshi_yes: bool,
        kbbo_bid: Option<f64>,
        kbbo_ask: Option<f64>,
        collar_ticks: u32,
    ) -> f64 {
        let band = collar_ticks as f64 * 0.01;
        let cap = if kalshi_yes {
            kbbo_ask.map(|ask| ((ask + band + 1e-9).clamp(0.01, 0.99) * 100.0).floor() / 100.0)
        } else {
            kbbo_bid.map(|bid| (((1.0 - bid) + band + 1e-9).clamp(0.01, 0.99) * 100.0).floor() / 100.0)
        };
        match cap {
            Some(c) => max_kalshi_px.min(c).clamp(0.01, 0.99),
            None => max_kalshi_px,
        }
    }

    /// Returns true if the cached WS BBO is missing a sell-side bid or is provably pre-fill stale
    /// (e.g., our resting BID at `pm_fill_px` was just hit, yet WS still shows a bid above `pm_fill_px`).
    pub fn unwind_ws_bbo_is_stale(
        ws_bid: Option<f64>,
        ws_ask: Option<f64>,
        pm_yes: bool,
        pm_fill_px: f64,
    ) -> bool {
        let sell_bid = if pm_yes { ws_bid } else { ws_ask.map(|a| 1.0 - a) };
        match sell_bid {
            None => true,
            Some(b) => b > pm_fill_px + 1e-9,
        }
    }

    /// PM US unwind size for a maker hedge remainder. PM US rejects quantities below the market minimum
    /// (1 contract when the market does not allow partial contracts), so a fractional remainder left by a
    /// fractional Kalshi hedge fill (e.g. 0.01 of 1 -> 0.99) is rounded UP to the next whole contract, capped at
    /// the PM contracts this hedge covers. The small Kalshi fill stays as dust and settles with the market.
    ///
    /// r21: the remainder is FLOORED to the PM quantity increment (PM_UNWIND_INCREMENT) instead of rounded up, so
    /// paired PM inventory (contracts already hedged on Kalshi) is never sold. E.g. 1 PM filled, 0.59 Kalshi hedged
    /// -> 0.41 unmatched -> 0 sellable: the 0.41 residual stays tracked as unhedged rather than selling the paired
    /// contract and leaving 0.59 naked on Kalshi. 1.41 unmatched -> sell 1.
    pub fn pm_unwind_qty(rem: f64, fill_qty: f64) -> f64 {
        if rem <= 1e-6 { return 0.0; }
        let inc = PM_UNWIND_INCREMENT;
        let q = ((rem + 1e-6) / inc).floor() * inc;
        let cap = ((fill_qty.max(0.0) + 1e-6) / inc).floor() * inc;
        q.min(cap).max(0.0)
    }

    /// r22 emergency-unwind ladder: slips (in $) under the live sell-side bid for the 4 Maker unwind steps.
    pub const MAKER_UNWIND_LADDER: [f64; 4] = [0.01, 0.03, 0.06, 0.10];

    /// Computes a clean 0.01-tick unwind sell limit price anchored to bbo (or pm_fill_px fallback).
    /// r22: an emergency unwind is no longer clamped to collar_ticks (risk::collar_for lets Purp::Unwind
    /// price through the book); the hard floor is the $1 unwind loss cap (unwind_ladder_step) and 0.01..=0.99.
    /// collar_ticks is kept in the signature for callers but no longer limits the price.
    pub fn unwind_step_price(
        bbo_bid: Option<f64>,
        bbo_ask: Option<f64>,
        pm_yes: bool,
        pm_fill_px: f64,
        slip: f64,
        collar_ticks: u32,
    ) -> f64 {
        let _ = collar_ticks; // r22: no collar clamp on emergency unwinds
        let raw = if pm_yes { bbo_bid } else { bbo_ask.map(|a| 1.0 - a) }
            .map(|p| p - slip)
            .unwrap_or(pm_fill_px - (slip + 0.02));
        ((raw.clamp(0.01, 0.99)) * 100.0).round() / 100.0
    }

    /// Cancel any remaining resting portion of pm_order_id before sending a PM unwind,
    /// preventing Self Match Prevention against our own resting maker quote on partial fills.
    pub fn cancel_before_unwind(&mut self, pm_order_id: &str, now_ms: f64) -> Option<MakerAction> {
        let mid = self.by_order_id.get(pm_order_id)?.clone();
        let q = self.quotes.get_mut(&mid)?;
        if q.state != QuoteState::Resting {
            return None;
        }
        q.state = QuoteState::Canceling;
        q.last_action_ms = now_ms;
        q.cancel_retries = 0;
        q.next_cancel_retry_ms = 0.0;
        self.stats_canceled += 1;
        Some(MakerAction::CancelOrder {
            match_id: q.match_id.clone(),
            order_id: pm_order_id.to_owned(),
            slug: q.pm_slug.clone(),
            reason: "partial_fill_unwind_smp",
        })
    }

    /// r22: one Maker emergency-unwind ladder step. px is the raw step price (unwind_step_price).
    /// If its estimated loss (proposal, using rem, same as the pre-send check) plus spent exceeds cap, the price is
    /// RAISED to the lowest 0.01 tick whose estimated loss fits the remaining cap (clamped, never below the cap floor).
    /// Returns None when even 0.99 does not fit (caller stops the ladder). A returned price may repeat an earlier
    /// step (after cap or 0.01-floor clamping); the caller skips it (unwind_px_sent) and tries the next step.
    pub fn unwind_ladder_step(px: f64, entry: f64, rem: f64, spent: f64, cap: f64) -> Option<f64> {
        if spent + Self::unwind_proposal(entry, px, rem) <= cap + 1e-9 { return Some(px); }
        let mut c = (px * 100.0).round() as i64 + 1;
        while c <= 99 {
            let q = c as f64 / 100.0;
            if spent + Self::unwind_proposal(entry, q, rem) <= cap + 1e-9 { return Some(q); }
            c += 1;
        }
        None
    }

    /// r22: true if px was already sent earlier in this unwind ladder.
    pub fn unwind_px_sent(sent: &[f64], n_sent: usize, px: f64) -> bool {
        sent[..n_sent].iter().any(|s| (s - px).abs() < 1e-9)
    }

    pub fn unwind_proposal(entry: f64, exit: f64, rem: f64) -> f64 {
        (entry - exit).max(0.0) * rem
            + crate::engine::max_fee_for_cap(crate::fees::Venue::Pm, rem, exit)
    }

    pub fn risk_blocked(&self) -> bool {
        self.circuit_broken_why.is_some()
            || self.quotes.values().any(|q| matches!(q.state, QuoteState::Unknown | QuoteState::Verifying))
    }

    pub fn abort_local_post(&mut self, idem_key: &str) {
        if let Some(mid) = self.by_idem.remove(idem_key) {
            if let Some(q) = self.quotes.remove(&mid) {
                if let Some(oid) = q.order_id {
                    self.by_order_id.remove(&oid);
                }
                self.posts_today = self.posts_today.saturating_sub(1);
                self.stats_posted = self.stats_posted.saturating_sub(1);
            }
        }
    }

    /// Record outcome of a live HedgeFill execution to drive consecutive-unwind / failed-unwind breakers.
    pub fn record_hedge_outcome(&mut self, unwound: bool, unwind_failed: bool, now_ms: f64) -> Vec<MakerAction> {
        if unwind_failed {
            return self.trip_circuit_breaker(now_ms, "failed_pm_unwind".into());
        }
        if unwound {
            self.consecutive_unwinds = self.consecutive_unwinds.saturating_add(1);
            if self.consecutive_unwinds >= MAX_CONSECUTIVE_UNWINDS {
                return self.trip_circuit_breaker(
                    now_ms,
                    format!("consecutive_unwinds({})", self.consecutive_unwinds),
                );
            }
        } else {
            self.consecutive_unwinds = 0;
            self.stats_hedged_fills = self.stats_hedged_fills.saturating_add(1);
        }
        vec![]
    }

    pub fn on_private_ws_connected(&mut self) {
        self.private_ws_connected = true;
    }

    /// Fail-closed: if the PM private WS disconnects, latch cancel_on_ack on Submitting quotes,
    /// mark Resting quotes Canceling, and emit CancelAll so we never hold unmonitored resting orders.
    pub fn on_private_ws_disconnected(&mut self, now_ms: f64) -> Vec<MakerAction> {
        self.private_ws_connected = false;
        let had_any = !self.quotes.is_empty();
        // r24: CancelAll first (see trip_circuit_breaker), then the per-order cancels.
        let mut actions = Vec::new();
        if had_any {
            actions.push(MakerAction::CancelAll { reason: "private_ws_disconnected" });
        }
        actions.extend(self.cancel_all(now_ms, "private_ws_disconnected"));
        actions
    }

    pub fn cancel_all(&mut self, now_ms: f64, reason: &'static str) -> Vec<MakerAction> {
        let mut actions = Vec::new();
        for q in self.quotes.values_mut() {
            match q.state {
                QuoteState::Submitting => {
                    q.cancel_on_ack = true;
                }
                QuoteState::Resting => {
                    if let Some(oid) = q.order_id.clone() {
                        q.state = QuoteState::Canceling;
                        q.last_action_ms = now_ms;
                        q.cancel_retries = 0;
                        q.next_cancel_retry_ms = 0.0;
                        self.stats_canceled += 1;
                        actions.push(MakerAction::CancelOrder {
                            match_id: q.match_id.clone(),
                            order_id: oid,
                            slug: q.pm_slug.clone(),
                            reason,
                        });
                    }
                }
                QuoteState::Canceling | QuoteState::Unknown | QuoteState::Verifying => {}
            }
        }
        actions
    }

    /// Evaluate a candidate pair on book update: either cancel (or latch cancel_on_ack) an existing
    /// r17: start holding HedgeFill actions for a buffered Private WS batch.
    pub fn begin_fill_batch(&mut self) { self.batch_held = Some(Vec::new()); }

    /// r17: while a batch is open, hold HedgeFill actions (state/cum_qty accounting already applied);
    /// other actions pass through unchanged and in order.
    pub fn batch_filter(&mut self, acts: Vec<MakerAction>) -> Vec<MakerAction> {
        let Some(held) = self.batch_held.as_mut() else { return acts; };
        let mut out = Vec::new();
        for a in acts {
            if matches!(a, MakerAction::HedgeFill { .. }) { held.push(a); } else { out.push(a); }
        }
        out
    }

    /// r17: end the batch and return held HedgeFill actions with those for the same pm_order_id merged
    /// into one (sum of fill_qty, qty-weighted pm_fill_px, lowest max_kalshi_px, last hedge_seq).
    pub fn end_fill_batch(&mut self) -> Vec<MakerAction> {
        let held = self.batch_held.take().unwrap_or_default();
        coalesce_hedge_fills(held)
    }

    /// r17: effective Kalshi depth multiple, never below MIN_KALSHI_DEPTH_MULT_FLOOR.
    #[inline]
    pub fn depth_mult(&self) -> f64 { self.cfg.min_kalshi_depth_mult.max(MIN_KALSHI_DEPTH_MULT_FLOOR) }

    /// r21: highest Kalshi hedge price whose resting depth counts toward Maker's depth check for this pair side:
    /// the break-even hedge price (max_kalshi_px_for) of the resting quote, or of the quote that would be posted now.
    /// Falls back to the best ask (top-of-book only) when no quote price can be derived.
    pub fn kalshi_depth_limit_px(&self, match_id: &str, pm_yes: bool, kalshi_yes: bool, k_ask: f64, pm_bid: Option<f64>, pm_ask: Option<f64>) -> f64 {
        if let Some(q) = self.quotes.get(match_id) {
            if q.pm_yes == pm_yes && q.kalshi_yes == kalshi_yes { return max_kalshi_px_for(q.pm_px, k_ask); }
            return k_ask;
        }
        let Some(target_px) = target_pm_maker_px(k_ask, self.cfg.min_edge_pct) else { return k_ask };
        let quote_px = match pm_bid { Some(b) => entry_quote_px(target_px, b, pm_ask), None => target_px };
        max_kalshi_px_for(quote_px, k_ask)
    }

    /// r17: cancel lead before settlement. 15m markets keep the configured lead; hourly/daily strikes use at
    /// least HOURLY_CANCEL_BEFORE_EXPIRY_S (adverse maker fills clustered in the last ~6 min before hourly expiry).
    #[inline]
    fn expiry_lead_s(&self, match_id: &str) -> f64 {
        let base = self.cfg.cancel_before_expiry_s.max(30.0);
        if match_id.ends_with("|updown15m") { base } else { base.max(HOURLY_CANCEL_BEFORE_EXPIRY_S) }
    }

    /// r17: refresh liveness of resting quotes whose Kalshi book is still seq_ok on a connected shard that
    /// received a frame within MAX_QUOTE_AGE_MS. A quiet strike with no deltas is not a stale feed.
    pub fn refresh_kalshi_liveness(&mut self, now_ms: f64, book_live: impl Fn(&str) -> bool) {
        for q in self.quotes.values_mut() {
            if book_live(&q.kalshi_ticker) && now_ms > q.last_kalshi_rx_ms {
                q.last_kalshi_rx_ms = now_ms;
            }
        }
    }

    /// quote whose edge/depth/freshness degraded, or post a new passive PM quote if eligible.
    pub fn on_pair_book(
        &mut self,
        inp: &PairQuoteInput,
        now_utc: Ts,
        now_ms: f64,
        idem_gen: impl FnOnce() -> String,
    ) -> Vec<MakerAction> {
        let mut actions = Vec::new();
        if !self.cfg.enabled {
            return actions;
        }
        if self.cfg.exclude_15m && inp.match_id.ends_with("|updown15m") {
            return actions;
        }
        let depth_mult = self.depth_mult();
        let expiry_lead_us = (self.expiry_lead_s(&inp.match_id) * 1_000_000.0) as Ts;
        let near_expiry = inp.settle_utc <= now_utc.saturating_add(expiry_lead_us);

        // 1. Existing quote management: cancel immediately (or latch cancel_on_ack if Submitting)
        // when Kalshi moved, depth thinned, feed went stale, or near expiry.
        if let Some(q) = self.quotes.get_mut(&inp.match_id) {
            if q.pm_yes == inp.pm_yes && q.kalshi_yes == inp.kalshi_yes {
                if inp.k_age_ms <= MAX_QUOTE_AGE_MS && inp.k_age_ms.is_finite() {
                    let k_rx = now_ms - inp.k_age_ms.max(0.0);
                    if k_rx > q.last_kalshi_rx_ms {
                        q.last_kalshi_rx_ms = k_rx;
                    }
                }
                let edge_now = maker_pair_edge(q.pm_px, inp.k_ask);
                let min_keep_edge = (self.cfg.min_edge_pct * 0.75).max(0.01);
                let min_keep_depth = q.qty * depth_mult * 0.75;
                let thin_kalshi = inp.k_ask_size + 1e-9 < min_keep_depth;
                let stale_k = inp.k_age_ms > MAX_QUOTE_AGE_MS;
                // r21: no usable Kalshi book (missing, !seq_ok, or no ask on the hedge side) -> cancel immediately.
                let k_unavailable = !(inp.k_ask_size > 0.0) || !(inp.k_ask < 1.0);
                let reason = if near_expiry {
                    Some("near_expiry")
                } else if stale_k {
                    Some("kalshi_feed_stale")
                } else if k_unavailable {
                    Some("kalshi_book_unavailable")
                } else if thin_kalshi {
                    Some("kalshi_depth_dropped")
                } else if edge_now < min_keep_edge {
                    Some("kalshi_moved_edge_gone")
                } else if q.state == QuoteState::Resting
                    && inp.pm_bid.is_some_and(|b| b > q.pm_px + 1e-9)
                    && now_ms - self.last_reprice_ms >= REPRICE_GLOBAL_GAP_MS
                {
                    // r24: strictly outbid on PM US. Only reached when nothing adverse fired above.
                    let used = match self.reprice_log.get(&inp.match_id) {
                        Some(&(start, n)) if now_ms - start < REPRICE_WINDOW_MS => n,
                        _ => 0,
                    };
                    match outbid_decision(q.pm_px, now_ms - q.resting_since_ms, inp.pm_bid, inp.pm_ask, inp.pm_age_ms,
                        inp.k_ask, self.cfg.min_edge_pct, used) {
                        OutbidDecision::Hold => None,
                        OutbidDecision::Reprice { .. } => {
                            self.last_reprice_ms = now_ms;
                            let e = self.reprice_log.entry(inp.match_id.clone()).or_insert((now_ms, 0));
                            if now_ms - e.0 >= REPRICE_WINDOW_MS { *e = (now_ms, 0); }
                            e.1 += 1;
                            self.reprice_pending.insert(inp.match_id.clone());
                            self.stats_outbid_reprice += 1;
                            Some("pm_outbid_reprice")
                        }
                        OutbidDecision::Evict => {
                            self.last_reprice_ms = now_ms;
                            self.stats_outbid_evict += 1;
                            Some("pm_outbid_evict")
                        }
                    }
                } else {
                    None
                };
                if let Some(reason) = reason {
                    match q.state {
                        QuoteState::Submitting => {
                            q.cancel_on_ack = true;
                        }
                        QuoteState::Resting => {
                            if let Some(oid) = q.order_id.clone() {
                                q.state = QuoteState::Canceling;
                                q.last_action_ms = now_ms;
                                q.cancel_retries = 0;
                                q.next_cancel_retry_ms = 0.0;
                                self.stats_canceled += 1;
                                actions.push(MakerAction::CancelOrder {
                                    match_id: q.match_id.clone(),
                                    order_id: oid,
                                    slug: q.pm_slug.clone(),
                                    reason,
                                });
                            }
                        }
                        QuoteState::Canceling | QuoteState::Unknown | QuoteState::Verifying => {}
                    }
                }
            }
            return actions;
        }

        // 2. New quote entry gates.
        if self.paused || self.circuit_broken_why.is_some() || !self.private_ws_connected || near_expiry {
            return actions;
        }
        // Fail-closed: if ANY quote has an ambiguous/Unknown order state, freeze all new quoting across all markets (C5/H8).
        // r24: also at most one quote in flight (Submitting) at a time (one pass with the Unknown check). The PM post
        // worker sends 1 POST/s and drops posts queued > 1.5 s, so a burst of N posts at 8-15 slots would expire in its
        // queue; one at a time, the next post is only created after the previous ack and waits at most ~1 s.
        if self.quotes.values().any(|q| matches!(q.state, QuoteState::Unknown | QuoteState::Submitting)) {
            return actions;
        }
        if self.cooldown_until_ms.get(&inp.match_id).is_some_and(|&u| now_ms < u) {
            return actions;
        }
        if self.posts_today >= self.max_posts_per_day {
            return actions;
        }
        if self.quotes.len() >= self.cfg.max_open_orders {
            return actions;
        }
        // Require fresh quotes on BOTH venues (never quote into stale Kalshi or stale PM books).
        if inp.k_age_ms > MAX_QUOTE_AGE_MS || inp.pm_age_ms > MAX_QUOTE_AGE_MS {
            return actions;
        }
        // r21: never post without a usable Kalshi hedge book.
        if !(inp.k_ask_size > 0.0) || !(inp.k_ask < 1.0) {
            return actions;
        }
        // Require live two-sided PM BBO (never quote blind into an unseen/one-sided PM book).
        let (Some(pm_bid), Some(pm_ask)) = (inp.pm_bid, inp.pm_ask) else {
            return actions;
        };
        if !(0.0 < pm_bid && pm_bid < pm_ask && pm_ask < 1.0) {
            return actions;
        }
        let Some(target_px) = target_pm_maker_px(inp.k_ask, self.cfg.min_edge_pct) else {
            return actions;
        };
        // Penny-improve PM best bid instead of overpaying at target_px (gains #1 queue priority
        // while keeping extra edge and avoiding outlier adverse-selection pricing).
        // r24: on a 1-tick PM spread join the best bid (same rule as outbid repricing) instead of skipping.
        let quote_px = entry_quote_px(target_px, pm_bid, Some(pm_ask));
        if !(0.10..=0.90).contains(&quote_px) {
            return actions;
        }
        // Strictly passive: must be strictly below PM best ask so post_only never crosses.
        if quote_px >= pm_ask - 1e-9 {
            return actions;
        }
        // Must be competitive (at or above current PM best bid).
        if quote_px + 1e-9 < pm_bid {
            self.stats_skip_below_pm_bid += 1;
            return actions;
        }
        if maker_pair_edge(quote_px, inp.k_ask) < self.cfg.min_edge_pct - 1e-9 {
            return actions;
        }

        // Size whole contracts so BOTH the PM maker leg AND the worst-case Kalshi taker hedge leg
        // (including kalshi_max_fee) stay strictly <= max_order_usd ($2.00 cap)!
        let worst_k = max_kalshi_px_for(quote_px, inp.k_ask);
        let max_qty_by_pm = (self.cfg.max_order_usd / quote_px).floor();
        let max_qty_by_k_depth = (inp.k_ask_size / self.depth_mult()).floor();
        let mut qty = max_qty_by_pm.min(max_qty_by_k_depth);
        let mut pm_cost_usd = 0.0;
        let mut k_cost_usd = 0.0;
        let mut est_cost_usd = 0.0;
        while qty >= 1.0 {
            let pm_cost = round(qty * quote_px, 4);
            let k_cost = round(qty * worst_k + kalshi_max_fee(qty, worst_k), 4);
            if pm_cost <= self.cfg.max_order_usd + 1e-9 && k_cost <= self.cfg.max_order_usd + 1e-9 {
                pm_cost_usd = pm_cost;
                k_cost_usd = k_cost;
                est_cost_usd = pm_cost.max(k_cost);
                break;
            }
            qty -= 1.0;
        }
        if qty < 1.0 {
            return actions;
        }
        if self.open_usd() + est_cost_usd > self.cfg.max_open_usd + 1e-9 {
            return actions;
        }

        let pm_yes_px = round(if inp.pm_yes { quote_px } else { 1.0 - quote_px }, 2);
        if !(0.01..=0.99).contains(&pm_yes_px) {
            return actions;
        }
        let Some(exp_us) = inp.settle_utc.checked_sub(expiry_lead_us) else {
            return actions;
        };
        let expiration_time_ms = exp_us / 1000;
        if expiration_time_ms <= 0 {
            return actions;
        }

        let idem_key = idem_gen();
        let q = MakerQuote {
            match_id: inp.match_id.clone(),
            pm_slug: inp.pm_slug.clone(),
            kalshi_ticker: inp.kalshi_ticker.clone(),
            pm_yes: inp.pm_yes,
            kalshi_yes: inp.kalshi_yes,
            pm_px: quote_px,
            pm_yes_px,
            qty,
            ref_kalshi_ask: inp.k_ask,
            pm_cost_usd,
            k_cost_usd,
            est_cost_usd,
            idem_key: idem_key.clone(),
            order_id: None,
            state: QuoteState::Submitting,
            cancel_on_ack: false,
            hedged_qty: 0.0,
            cum_filled_qty: 0.0,
            cum_notional_usd: 0.0,
            hedged_notional_usd: 0.0,
            reserved_k_cost_usd: 0.0,
            first_unhedged_ms: None,
            hedge_seq: 0,
            cancel_retries: 0,
            next_cancel_retry_ms: 0.0,
            last_action_ms: now_ms,
            last_kalshi_rx_ms: now_ms - inp.k_age_ms.max(0.0),
            settle_utc: inp.settle_utc,
            resting_since_ms: 0.0,
        };
        self.reprice_pending.remove(&inp.match_id);
        self.by_idem.insert(idem_key.clone(), inp.match_id.clone());
        self.quotes.insert(inp.match_id.clone(), q);
        self.posts_today = self.posts_today.saturating_add(1);
        self.stats_posted += 1;
        actions.push(MakerAction::PostOrder {
            match_id: inp.match_id.clone(),
            slug: inp.pm_slug.clone(),
            kalshi_ticker: inp.kalshi_ticker.clone(),
            pm_yes: inp.pm_yes,
            pm_yes_px,
            qty,
            expiration_time_ms,
            idem_key,
            pm_cost_usd,
            k_cost_usd,
            est_cost_usd,
        });
        actions
    }

    /// Periodic tick: pull resting quotes approaching expiry or with stale Kalshi feed, latch
    /// cancel_on_ack on Submitting quotes, retry failed cancels with exponential backoff, and
    /// trip circuit breaker if an Unknown quote lingers past UNKNOWN_TIMEOUT_MS.
    pub fn on_tick(&mut self, now_utc: Ts, now_ms: f64) -> Vec<MakerAction> {
        let mut actions = Vec::new();
        let base_lead_s = self.cfg.cancel_before_expiry_s.max(30.0);
        const FRACTIONAL_UNHEDGED_CANCEL_MS: f64 = 8_000.0;
        const FRACTIONAL_UNHEDGED_BREAKER_MS: f64 = 10_000.0;
        const CANCEL_VERIFY_DELAY_MS: f64 = 3_000.0;
        const CANCEL_TERMINAL_TIMEOUT_MS: f64 = 15_000.0;
        const VERIFY_TIMEOUT_MS: f64 = 5_000.0;
        let mut verify_timed_out: Option<String> = None;
        self.pending_evts.retain(|_, events| events.first().is_some_and(|(_, ev)| {
            self.quotes.values().any(|q| q.order_id.is_none() && q.pm_slug == ev.slug)
        }));
        if self.pending_evts.values().flatten().any(|(t,e)| {
            (e.cum_qty > 0.0 || !e.cum_qty.is_finite()) && now_ms - t >= FRACTIONAL_UNHEDGED_BREAKER_MS
        }) {
            return self.trip_circuit_breaker(now_ms, "unbound_fill_timeout".into());
        }
        let mut unknown_timed_out = false;
        let mut cancel_timed_out: Option<String> = None;
        let mut frac_timed_out: Option<String> = None;
        for q in self.quotes.values_mut() {
            let lead_s = if q.match_id.ends_with("|updown15m") { base_lead_s } else { base_lead_s.max(HOURLY_CANCEL_BEFORE_EXPIRY_S) };
            let near_exp = q.settle_utc <= now_utc.saturating_add((lead_s * 1_000_000.0) as Ts);
            let stale_k = now_ms - q.last_kalshi_rx_ms > MAX_QUOTE_AGE_MS;
            let rem_unhedged = (q.cum_filled_qty - q.hedged_qty).max(0.0);
            let frac_age = q.first_unhedged_ms.filter(|_| rem_unhedged > 1e-6).map(|t| now_ms - t);
            let frac_cancel = frac_age.is_some_and(|a| a >= FRACTIONAL_UNHEDGED_CANCEL_MS);
            if frac_age.is_some_and(|a| a >= FRACTIONAL_UNHEDGED_BREAKER_MS) && frac_timed_out.is_none() {
                frac_timed_out = Some(format!("fractional_unhedged_timeout({},{:.4})", q.match_id, rem_unhedged));
            }
            match q.state {
                QuoteState::Submitting if near_exp || stale_k || frac_cancel => {
                    q.cancel_on_ack = true;
                }
                QuoteState::Resting if near_exp || stale_k || frac_cancel => {
                    if let Some(oid) = q.order_id.clone() {
                        q.state = QuoteState::Canceling;
                        q.last_action_ms = now_ms;
                        q.cancel_retries = 0;
                        q.next_cancel_retry_ms = 0.0;
                        self.stats_canceled += 1;
                        actions.push(MakerAction::CancelOrder {
                            match_id: q.match_id.clone(),
                            order_id: oid,
                            slug: q.pm_slug.clone(),
                            reason: if frac_cancel {
                                "fractional_unhedged_sla"
                            } else if near_exp {
                                "expiry_cutoff"
                            } else {
                                "kalshi_feed_stale"
                            },
                        });
                    }
                }
                QuoteState::Canceling
                    if q.next_cancel_retry_ms > 0.0
                        && now_ms >= q.next_cancel_retry_ms
                        && q.cancel_retries <= MAX_CANCEL_RETRIES =>
                {
                    if let Some(oid) = q.order_id.clone() {
                        q.next_cancel_retry_ms = 0.0;
                        q.last_action_ms = now_ms;
                        actions.push(MakerAction::CancelOrder {
                            match_id: q.match_id.clone(),
                            order_id: oid,
                            slug: q.pm_slug.clone(),
                            reason: "cancel_retry",
                        });
                    }
                }
                QuoteState::Canceling
                    if self.private_ws_connected
                        && q.next_cancel_retry_ms == 0.0
                        && now_ms - q.last_action_ms >= CANCEL_VERIFY_DELAY_MS =>
                {
                    if let Some(oid) = q.order_id.clone() {
                        q.state = QuoteState::Verifying;
                        q.last_action_ms = now_ms;
                        actions.push(MakerAction::VerifyOrder {
                            match_id: q.match_id.clone(),
                            order_id: oid,
                            slug: q.pm_slug.clone(),
                        });
                    }
                }
                QuoteState::Canceling if now_ms - q.last_action_ms > CANCEL_TERMINAL_TIMEOUT_MS => {
                    if cancel_timed_out.is_none() {
                        cancel_timed_out = Some(format!(
                            "cancel_terminal_timeout({},{:?})",
                            q.match_id, q.order_id
                        ));
                    }
                }
                QuoteState::Unknown if now_ms - q.last_action_ms > UNKNOWN_TIMEOUT_MS => {
                    unknown_timed_out = true;
                }
                QuoteState::Verifying if now_ms - q.last_action_ms > VERIFY_TIMEOUT_MS => {
                    if verify_timed_out.is_none() {
                        verify_timed_out = Some(format!("order_verify_timeout({},{:?})", q.match_id, q.order_id));
                    }
                }
                _ => {}
            }
        }
        if let Some(why) = verify_timed_out {
            actions.extend(self.trip_circuit_breaker(now_ms, why));
        }
        if unknown_timed_out {
            actions.extend(self.trip_circuit_breaker(now_ms, "unknown_post_timeout".into()));
        }
        if let Some(why) = cancel_timed_out {
            actions.extend(self.trip_circuit_breaker(now_ms, why));
        }
        if let Some(why) = frac_timed_out {
            actions.extend(self.trip_circuit_breaker(now_ms, why));
        }
        actions
    }

    /// Handle REST response from off-loop post worker for POST /v2/orders.
    /// `definite_reject`: true for HTTP 4xx (including POST_ONLY_WOULD_CROSS); false for ambiguous timeout/5xx.
    /// `stale_dropped`: true when pm-maker-post dropped a stale queued command before sending.
    pub fn on_post_ack(
        &mut self,
        idem_key: &str,
        order_id: Option<String>,
        accepted: bool,
        definite_reject: bool,
        post_only_rejected: bool,
        stale_dropped: bool,
        now_ms: f64,
    ) -> Vec<MakerAction> {
        let mut actions = Vec::new();
        if let Some(previous) = self.bindings.get(idem_key) {
            if !accepted || order_id.as_ref() != Some(previous) {
                return self.trip_circuit_breaker(now_ms, "conflicting_duplicate_ack".into());
            }
            return actions;
        }
        if accepted && order_id.as_ref().is_none_or(|id| id.trim().is_empty()) {
            return self.trip_circuit_breaker(now_ms, "accepted_without_id".into());
        }
        let Some(mid) = self.by_idem.get(idem_key).cloned() else {
            return actions;
        };
        if !accepted {
            if stale_dropped {
                self.by_idem.remove(idem_key);
                if let Some(q) = self.quotes.remove(&mid) {
                    if let Some(oid) = q.order_id {
                        self.by_order_id.remove(&oid);
                    }
                }
                return actions;
            }
            if post_only_rejected {
                self.stats_post_only_rejects += 1;
                self.consecutive_non_po_errors = 0;
                self.set_cooldown(&mid, now_ms + COOLDOWN_POST_ONLY_MS);
            } else {
                self.consecutive_non_po_errors = self.consecutive_non_po_errors.saturating_add(1);
                if definite_reject {
                    self.set_cooldown(&mid, now_ms + COOLDOWN_REJECT_MS);
                }
            }
            if definite_reject {
                self.by_idem.remove(idem_key);
                if let Some(q) = self.quotes.remove(&mid) {
                    if let Some(oid) = q.order_id {
                        self.by_order_id.remove(&oid);
                    }
                }
            } else if let Some(q) = self.quotes.get_mut(&mid) {
                // Ambiguous timeout/5xx: keep quote tracked in Unknown so we do not re-quote match_id
                // and still hedge if a Private WS fill arrives.
                q.state = QuoteState::Unknown;
                q.cancel_on_ack = true;
                q.last_action_ms = now_ms;
            }
            let unknown_n = self.quotes.values().filter(|q| q.state == QuoteState::Unknown).count();
            if self.consecutive_non_po_errors >= MAX_CONSECUTIVE_NON_PO_ERRORS {
                actions.extend(self.trip_circuit_breaker(
                    now_ms,
                    format!("consecutive_post_errors({})", self.consecutive_non_po_errors),
                ));
            } else if unknown_n >= MAX_UNKNOWN_QUOTES {
                actions.extend(self.trip_circuit_breaker(
                    now_ms,
                    format!("multiple_unknown_quotes({})", unknown_n),
                ));
            }
            return actions;
        }
        self.consecutive_non_po_errors = 0;
        if let Some(oid) = order_id.as_deref() {
            if self.by_order_id.contains_key(oid) || self.terminal_orders.contains(oid) {
                // Check BEFORE dropping the idem lookup: the quote must never be left in Submitting (unreachable
                // by later acks, never drained). Keep it tracked as Unknown so it blocks risk until reconciled.
                if let Some(q) = self.quotes.get_mut(&mid) {
                    if q.idem_key == idem_key {
                        q.state = QuoteState::Unknown;
                        q.cancel_on_ack = true;
                        q.last_action_ms = now_ms;
                    }
                }
                return self.trip_circuit_breaker(now_ms, "duplicate_order_binding".into());
            }
        }
        self.by_idem.remove(idem_key);
        if let Some(oid) = order_id {
            self.bindings.insert(idem_key.to_owned(), oid.clone());
            let mut bound = false;
            if let Some(q) = self.quotes.get_mut(&mid) {
                if q.idem_key != idem_key {
                    return actions;
                }
                if let Some(prev_oid) = q.order_id.as_ref() {
                    if prev_oid != &oid {
                        // Contradictory order_id on ack: quarantine via circuit breaker.
                        let why = format!("contradictory_post_ack({}!={})", prev_oid, oid);
                        return self.trip_circuit_breaker(now_ms, why);
                    }
                }
                q.order_id = Some(oid.clone());
                self.by_order_id.insert(oid.clone(), mid.clone());
                bound = true;
                if q.cancel_on_ack || !self.private_ws_connected || self.paused || self.circuit_broken_why.is_some() {
                    if q.state != QuoteState::Canceling {
                        q.state = QuoteState::Canceling;
                        q.last_action_ms = now_ms;
                        q.cancel_retries = 0;
                        q.next_cancel_retry_ms = 0.0;
                        self.stats_canceled += 1;
                        actions.push(MakerAction::CancelOrder {
                            match_id: q.match_id.clone(),
                            order_id: oid.clone(),
                            slug: q.pm_slug.clone(),
                            reason: if q.cancel_on_ack { "stale_on_post_ack" } else { "post_ack_while_disconnected" },
                        });
                    }
                } else if q.state == QuoteState::Submitting {
                    q.state = QuoteState::Resting;
                    q.last_action_ms = now_ms;
                    q.resting_since_ms = now_ms;
                }
            }
            if bound {
                if let Some(buffered) = self.pending_evts.remove(&oid) {
                    for (received, ev) in buffered {
                        actions.extend(self.on_order_evt(&ev, received));
                    }
                }
            }
        }
        actions
    }

    /// Handle REST response from off-loop cancel worker for POST /v1/order/{id}/cancel.
    /// Note: HTTP 200 only means cancel_accepted (NOT confirmed final state); quote stays Canceling
    /// until Private WS delivers terminal state. On !ok, schedule bounded exponential retry in on_tick,
    /// and if MAX_CANCEL_RETRIES is exhausted, escalate to circuit breaker + CancelAll!
    pub fn on_cancel_ack(&mut self, order_id: &str, ok: bool, now_ms: f64) -> Vec<MakerAction> {
        if ok {
            return vec![];
        }
        let mut exhausted = false;
        if let Some(mid) = self.by_order_id.get(order_id).cloned() {
            if let Some(q) = self.quotes.get_mut(&mid) {
                if q.state == QuoteState::Canceling {
                    if q.cancel_retries < MAX_CANCEL_RETRIES {
                        q.cancel_retries += 1;
                        let delay_ms = 500.0 * (1u32 << (q.cancel_retries - 1)) as f64;
                        q.next_cancel_retry_ms = now_ms + delay_ms;
                    } else {
                        exhausted = true;
                    }
                }
            }
        }
        if exhausted {
            return self.trip_circuit_breaker(now_ms, format!("cancel_retries_exhausted({})", order_id));
        }
        vec![]
    }

    /// Handle a PM Private WebSocket order update (or snapshot entry, or REST v2 execution).
    /// Handles partial fills, duplicate frames (via cumulative hedged_qty), cancel-vs-fill races,
    /// per-market cooldowns, and orphan resting orders seen on reconnect/startup snapshots!
    pub fn on_order_evt(&mut self, evt: &PmOrderEvt, now_ms: f64) -> Vec<MakerAction> {
        let mut actions = Vec::new();
        let is_terminal = matches!(
            evt.state.as_str(),
            "ORDER_STATE_FILLED" | "ORDER_STATE_CANCELED" | "ORDER_STATE_REJECTED" | "ORDER_STATE_EXPIRED"
        );
        let cancel_like = matches!(evt.state.as_str(), "ORDER_STATE_CANCELED" | "ORDER_STATE_EXPIRED");
        let no_fill_evidence = evt.last_shares.abs() <= 1e-9 && evt.last_px.is_none();
        if self.terminal_orders.contains(&evt.id) {
            let Some(&total) = self.terminal_totals.get(&evt.id) else { return actions };
            let new_total = if evt.cum_qty.is_finite() {
                evt.cum_qty
            } else if evt.last_shares.is_finite() && evt.last_shares > 1e-9 {
                total + evt.last_shares
            } else if (cancel_like || evt.state == "ORDER_STATE_REJECTED") && no_fill_evidence {
                // Duplicate terminal frame without totals and without fill evidence: nothing new.
                return actions;
            } else {
                // Unquantifiable late evidence: never auto-trade it, halt fully for reconciliation.
                actions.extend(self.trip_circuit_breaker(now_ms, format!("late_terminal_conflict({})", evt.id)));
                self.paused = true;
                return actions;
            };
            if new_total > total + 1e-9 {
                return self.late_terminal_fill(&evt.id, new_total, now_ms);
            }
            return actions;
        }
        let mid = match self.by_order_id.get(&evt.id).cloned() {
            Some(m) => m,
            None => {
                // Evidence only. The POST acknowledgment is the sole binding authority.
                if self.quotes.values().any(|q| q.pm_slug == evt.slug && q.order_id.is_none()) {
                    if evt.id.is_empty() || evt.order_side.as_ref().map_or(0, String::len) + evt.id.len() + evt.slug.len() + evt.state.len()
                        + evt.exec_type.len() + evt.reject_reason.as_ref().map_or(0, String::len) > 4096
                        || (self.pending_evts.len() >= 64 && !self.pending_evts.contains_key(&evt.id))
                        || self.pending_evts.get(&evt.id).is_some_and(|v| v.len() >= 64)
                    {
                        return self.trip_circuit_breaker(now_ms, "pre_ack_evidence_capacity".into());
                    }
                    self.pending_evts.entry(evt.id.clone()).or_default().push((now_ms, evt.clone()));
                }
                return actions;
            }
        };

        let mut remove_quote = false;
        let mut had_fill = false;
        let mut quarantine_why: Option<String> = None;
        let mut cum = evt.cum_qty;
        if let Some(q) = self.quotes.get_mut(&mid) {
            let identity_ok = side_matches(evt.order_side.as_deref(), evt.order_intent.as_deref(), q.pm_yes)
                && evt.slug == q.pm_slug
                && q.order_id.as_ref() == Some(&evt.id);
            if identity_ok && cum.is_nan() && cancel_like && no_fill_evidence {
                // Routine cancel/expire frames may omit cumQuantity. Accept only with proof of no new fill
                // (quantity matches and quantity - leaves == local cum); otherwise verify off-loop before deciding.
                let proven = evt.order_qty.is_some_and(|oq| {
                    evt.leaves_qty > 1e-9
                        && (oq - q.qty).abs() <= 1e-9
                        && ((oq - evt.leaves_qty) - q.cum_filled_qty).abs() <= 1e-9
                });
                if proven {
                    cum = q.cum_filled_qty;
                } else {
                    if q.state != QuoteState::Verifying {
                        q.state = QuoteState::Verifying;
                        q.last_action_ms = now_ms;
                        actions.push(MakerAction::VerifyOrder {
                            match_id: q.match_id.clone(),
                            order_id: evt.id.clone(),
                            slug: q.pm_slug.clone(),
                        });
                    }
                    return actions;
                }
            }
            if !identity_ok {
                quarantine_why = Some("bound_order_market_mismatch".into());
            } else if is_terminal && (cum + 1e-9 < q.cum_filled_qty
                || (evt.state == "ORDER_STATE_FILLED" && cum == 0.0)) {
                quarantine_why = Some("inconsistent_terminal_total".into());
            } else if !cum.is_finite() || cum < 0.0 || cum > q.qty + 1e-9 {
                quarantine_why = Some(format!("invalid_or_overfill_cum_qty({:.4}>{:.4},ord={})", cum, q.qty, evt.id));
            } else if cum > q.cum_filled_qty {
                let delta_cum = cum - q.cum_filled_qty;
                let out = |p: f64| if q.pm_yes { p } else { 1.0 - p };
                let delta = match (evt.avg_px, evt.last_px) {
                    (Some(p), _) if p.is_finite() && p > 0.0 && p < 1.0 =>
                        cum * out(p) - q.cum_notional_usd,
                    (None, Some(p)) if (evt.last_shares - delta_cum).abs() <= 1e-9 =>
                        delta_cum * out(p),
                    _ => f64::NAN,
                };
                if !delta.is_finite() || delta <= 0.0 || delta >= delta_cum {
                    quarantine_why = Some("unverifiable_fill_price".into());
                } else {
                    q.cum_notional_usd += delta;
                    q.cum_filled_qty = cum;
                }
            }
            if quarantine_why.is_some() {
                // Do not emit any HedgeFill on overfill/corrupt frame; quarantine immediately below.
            } else {
                let unhedged = (q.cum_filled_qty - q.hedged_qty).max(0.0);
                let whole_to_hedge = (unhedged + 1e-9).floor();
                let unhedged_notional = (q.cum_notional_usd - q.hedged_notional_usd).max(0.0);
                let fill_px = if unhedged > 1e-9 && unhedged_notional > 0.0 {
                    round((unhedged_notional / unhedged).clamp(0.01, 0.99), 6)
                } else {
                    evt.avg_px
                        .map(|yp| if q.pm_yes { yp } else { round(1.0 - yp, 4) })
                        .unwrap_or(q.pm_px)
                };
                if whole_to_hedge >= 1.0 {
                    // Enforce per-parent cumulative Kalshi max-order-USD cap across split partial fills (H2)
                    // without shrinking entry qty: decrement max_kalshi_px if split fee rounding would exceed budget.
                    let mut max_kalshi_px = max_kalshi_px_for(fill_px, q.ref_kalshi_ask);
                    let budget = (self.cfg.max_order_usd - q.reserved_k_cost_usd).max(0.0);
                    while max_kalshi_px > 0.01
                        && whole_to_hedge * max_kalshi_px + kalshi_max_fee(whole_to_hedge, max_kalshi_px)
                            > budget + 1e-9
                    {
                        max_kalshi_px = round(max_kalshi_px - 0.01, 2);
                    }
                    let child_cost = whole_to_hedge * max_kalshi_px + kalshi_max_fee(whole_to_hedge, max_kalshi_px);
                    if child_cost > budget + 1e-9 {
                        quarantine_why = Some(format!(
                            "split_hedge_cap_exceeded(cost={:.4}>budget={:.4},ord={})",
                            child_cost, budget, evt.id
                        ));
                    } else {
                        // Advance hedged_qty, hedged_notional_usd, reserved_k_cost_usd & hedge_seq BEFORE emitting
                        // so duplicate frames can never double-hedge or reuse the same (attempt_id, m).
                        q.hedged_qty += whole_to_hedge;
                        q.hedged_notional_usd = (q.hedged_notional_usd + whole_to_hedge * fill_px).min(q.cum_notional_usd);
                        q.reserved_k_cost_usd += child_cost;
                        q.hedge_seq = q.hedge_seq.saturating_add(1);
                        had_fill = true;
                        actions.push(MakerAction::HedgeFill {
                            match_id: q.match_id.clone(),
                            pm_slug: q.pm_slug.clone(),
                            pm_yes: q.pm_yes,
                            kalshi_ticker: q.kalshi_ticker.clone(),
                            kalshi_yes: q.kalshi_yes,
                            fill_qty: whole_to_hedge,
                            pm_fill_px: fill_px,
                            max_kalshi_px,
                            pm_order_id: evt.id.clone(),
                            hedge_seq: q.hedge_seq,
                        });
                    }
                }

                let rem_after = (q.cum_filled_qty - q.hedged_qty).max(0.0);
                if rem_after > 1e-6 {
                    if q.first_unhedged_ms.is_none() {
                        q.first_unhedged_ms = Some(now_ms);
                    }
                } else {
                    q.first_unhedged_ms = None;
                }

                if quarantine_why.is_none() && is_terminal {
                    if rem_after > 1e-6 && rem_after < 1.0 {
                        had_fill = true;
                        actions.push(MakerAction::UnwindSublot {
                            match_id: q.match_id.clone(),
                            slug: q.pm_slug.clone(),
                            pm_yes: q.pm_yes,
                            qty: round(rem_after, 4),
                            pm_fill_px: fill_px,
                            pm_order_id: evt.id.clone(),
                        });
                    }
                    remove_quote = true;
                }
            }
        }

        if let Some(why) = quarantine_why {
            // A quarantined frame on our bound order may still be real inventory: book everything held but not
            // handed to a hedge as open unhedged exposure (no auto-trade), then trip the full breaker.
            let rec = self.quotes.get(&mid).and_then(|q| {
                let mut held = q.cum_filled_qty;
                if cum.is_finite() && cum > held {
                    held = cum;
                }
                if !cum.is_finite() && evt.last_shares.is_finite() && evt.last_shares > 0.0 {
                    held += evt.last_shares;
                }
                let open = held - q.hedged_qty;
                (open > 1e-9).then(|| MakerAction::RecordUnhedged {
                    key: format!("mk-unh-{}", q.order_id.as_deref().unwrap_or(&evt.id)),
                    slug: q.pm_slug.clone(),
                    pm_yes: q.pm_yes,
                    qty: round(open, 4),
                    usd: round(open * q.pm_px, 6),
                    reason: why.clone(),
                })
            });
            actions.extend(self.trip_circuit_breaker(now_ms, why));
            self.paused = true;
            actions.extend(rec);
            return actions;
        }

        let was_reprice = remove_quote && self.reprice_pending.remove(&mid);
        if had_fill {
            self.set_cooldown(&mid, now_ms + COOLDOWN_FILL_MS);
        } else if remove_quote {
            self.set_cooldown(&mid, now_ms + if was_reprice { REPRICE_COOLDOWN_MS } else { COOLDOWN_CANCEL_MS });
        }

        if remove_quote {
            if let Some(q) = self.quotes.remove(&mid) {
                self.by_idem.remove(&q.idem_key);
                if let Some(oid) = q.order_id {
                    self.by_order_id.remove(&oid);
                    self.settled_intents.push((q.idem_key.clone(), oid.clone()));
                    self.terminal_totals.insert(oid.clone(), q.cum_filled_qty);
                    self.terminal_meta.insert(oid.clone(), (q.pm_slug.clone(), q.pm_yes, q.pm_px, q.cum_filled_qty));
                    self.terminal_orders.insert(oid);
                }
            }
            if !evt.id.is_empty() {
                self.terminal_orders.insert(evt.id.clone());
            }
        }
        actions
    }

    /// A terminal (tombstoned) order later reports a higher cumulative fill (cancel-vs-fill race). Never auto-trade
    /// it: trip the full breaker (paused + CancelAll + cancel all other quotes) and book the excess as unhedged.
    fn late_terminal_fill(&mut self, order_id: &str, new_total: f64, now_ms: f64) -> Vec<MakerAction> {
        self.terminal_totals.insert(order_id.to_owned(), new_total);
        let mut actions = self.trip_circuit_breaker(now_ms, format!("late_terminal_fill({})", order_id));
        self.paused = true;
        if let Some((slug, pm_yes, px, base)) = self.terminal_meta.get(order_id).cloned() {
            let qty = new_total - base;
            if qty > 1e-9 {
                actions.push(MakerAction::RecordUnhedged {
                    key: format!("mk-late-{}", order_id),
                    slug,
                    pm_yes,
                    qty: round(qty, 4),
                    usd: round(qty * px, 6),
                    reason: "late_terminal_fill".into(),
                });
            }
        }
        actions
    }

    /// Result of the off-loop GET /v1/order/{id} requested by MakerAction::VerifyOrder.
    /// Clean (terminal, same identity, cum == local cum): replayed as an authoritative terminal frame.
    /// Failure, inconclusive reply, or an unreported fill: fail closed (full breaker; unreported fills are booked
    /// as unhedged exposure and the intent is left in the journal for manual reconciliation).
    pub fn on_verify_result(&mut self, order_id: &str, res: Result<PmOrderEvt, String>, now_ms: f64) -> Vec<MakerAction> {
        let Some(mid) = self.by_order_id.get(order_id).cloned() else {
            // Resolved meanwhile by a later frame: only a higher total matters (late-fill path).
            if let Ok(e) = &res {
                if e.id == order_id && e.cum_qty.is_finite() && self.terminal_orders.contains(order_id) {
                    return self.on_order_evt(e, now_ms);
                }
            }
            return vec![];
        };
        let Some((slug, pm_yes, pm_px, local_cum, hedged)) = self
            .quotes
            .get(&mid)
            .filter(|q| q.state == QuoteState::Verifying)
            .map(|q| (q.pm_slug.clone(), q.pm_yes, q.pm_px, q.cum_filled_qty, q.hedged_qty))
        else {
            return vec![];
        };
        let record = |held: f64, reason: &str| {
            let open = held - hedged;
            (open > 1e-9).then(|| MakerAction::RecordUnhedged {
                key: format!("mk-unh-{}", order_id),
                slug: slug.clone(),
                pm_yes,
                qty: round(open, 4),
                usd: round(open * pm_px, 6),
                reason: reason.into(),
            })
        };
        let e = match res {
            Ok(e) => e,
            Err(why) => {
                let rec = record(local_cum, "order_verify_failed");
                let mut a = self.trip_circuit_breaker(now_ms, format!("order_verify_failed({}): {}", order_id, why));
                self.paused = true;
                a.extend(rec);
                return a;
            }
        };
        let terminal = matches!(
            e.state.as_str(),
            "ORDER_STATE_FILLED" | "ORDER_STATE_CANCELED" | "ORDER_STATE_EXPIRED"
        );
        if e.id != order_id || e.slug != slug || !e.cum_qty.is_finite() || e.cum_qty < 0.0 || !terminal
            || !side_matches(e.order_side.as_deref(), e.order_intent.as_deref(), pm_yes)
        {
            let rec = record(local_cum, "order_verify_inconclusive");
            let mut a = self.trip_circuit_breaker(now_ms, format!("order_verify_inconclusive({})", order_id));
            self.paused = true;
            a.extend(rec);
            return a;
        }
        if e.cum_qty > local_cum + 1e-9 {
            let rec = record(e.cum_qty, "verify_found_unreported_fill");
            let mut a = self.trip_circuit_breaker(now_ms, format!("verify_found_unreported_fill({})", order_id));
            self.paused = true;
            a.extend(rec);
            // Tombstone (without retiring the journal intent) so later frames cannot double count.
            if let Some(q) = self.quotes.remove(&mid) {
                self.by_idem.remove(&q.idem_key);
                self.by_order_id.remove(order_id);
                self.terminal_totals.insert(order_id.to_owned(), e.cum_qty);
                self.terminal_meta.insert(order_id.to_owned(), (slug.clone(), pm_yes, pm_px, e.cum_qty));
                self.terminal_orders.insert(order_id.to_owned());
            }
            return a;
        }
        let mut proof = e;
        proof.last_shares = 0.0;
        proof.last_px = None;
        proof.is_snapshot = false;
        self.on_order_evt(&proof, now_ms)
    }

    /// Retire WS-proven terminal intents from the durable journal regardless of breaker / Unknown state, so clean
    /// orders are never reported as unresolved on restart. On a persistence failure the remaining intents are kept
    /// for the next attempt and the breaker trips.
    pub fn drain_settled_intents(&mut self, now_ms: f64, mut retire: impl FnMut(&str, &str) -> bool) -> Vec<MakerAction> {
        let mut finished = std::mem::take(&mut self.settled_intents).into_iter();
        while let Some((key, oid)) = finished.next() {
            if !retire(&key, &oid) {
                self.settled_intents.push((key, oid));
                self.settled_intents.extend(finished);
                return self.trip_circuit_breaker(now_ms, "maker_close_persistence".into());
            }
            self.unwind_spent.remove(&oid);
        }
        vec![]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tm::SEC;

    #[test]
    fn audit6_split_fee_cap() {
        let mut m=MakerManager::new(mk_cfg(),100);
        m.on_private_ws_connected();
        let inp=sample_input("A",0.60,50.0,Some(0.32),Some(0.44),1800*SEC);
        assert_eq!(m.on_pair_book(&inp,0,1000.0,||"local".into()).len(),1);
        assert_eq!(m.quotes["A"].qty,3.0);
        m.on_post_ack("local",Some("one".into()),true,false,false,false,1010.0);
        let mut cost=0.0;
        for i in 1..=3 {
            let mut e=audit_event("one",if i==3 {"ORDER_STATE_FILLED"}else{"ORDER_STATE_PARTIALLY_FILLED"},i as f64);
            e.avg_px=Some(0.33);
            for a in m.on_order_evt(&e,1100.0+i as f64) {
                if let MakerAction::HedgeFill{fill_qty,max_kalshi_px,..}=a {
                    cost+=fill_qty*max_kalshi_px+kalshi_max_fee(fill_qty,max_kalshi_px);
                }
            }
        }
        assert!(cost <= 2.0+1e-9,"split reservations = {cost}");
    }
    #[test]
    fn audit6_cumulative_vwap_must_not_price_delta() {
        let mut m=audit_mgr(true);
        let mut e=audit_event("one","ORDER_STATE_PARTIALLY_FILLED",1.0);
        e.avg_px=Some(0.34);
        let mut cost=0.0;
        for i in 1..=2 {
            if i==2 {e.avg_px=Some(0.35); e.cum_qty=2.0;}
            for a in m.on_order_evt(&e,1100.0+i as f64) {
                if let MakerAction::HedgeFill{fill_qty,pm_fill_px,..}=a {cost+=fill_qty*pm_fill_px;}
            }
        }
        assert!((cost-0.70).abs()<1e-9,"allocated {cost} vs cumulative 0.70");
    }
    fn audit_mgr(ack: bool) -> MakerManager {
        let mut cfg = mk_cfg();
        cfg.min_kalshi_depth_mult = 1.25;
        let mut m = MakerManager::new(cfg,100);
        m.on_private_ws_connected();
        let inp=sample_input("A",0.55,50.0,Some(0.35),Some(0.44),1800*SEC);
        assert_eq!(m.on_pair_book(&inp,0,1000.0,||"local".into()).len(),1);
        if ack {m.on_post_ack("local",Some("one".into()),true,false,false,false,1010.0);}
        m
    }
    fn audit_event(id:&str, state:&str, qty:f64) -> PmOrderEvt {
        PmOrderEvt { order_side: None, order_intent: None, order_qty: None, id:id.into(),slug:"btc-hourly-100k".into(),state:state.into(),
            cum_qty:qty,leaves_qty:0.0,avg_px:Some(0.36),last_shares:0.0,last_px:None,
            exec_type:String::new(),is_snapshot:false,reject_reason:None }
    }
    #[test]
    fn audit6_duplicate_cumulative_control() {
        let mut m=audit_mgr(true);
        let ev=audit_event("one","ORDER_STATE_PARTIALLY_FILLED",1.0);
        assert_eq!(m.on_order_evt(&ev,1100.0).len(),1);
        assert!(m.on_order_evt(&ev,1101.0).is_empty());
    }
    #[test]
    fn audit6_canceled_missing_cum_no_false_fill() {
        let mut m=audit_mgr(true);
        let raw=br#"{"orderSubscriptionUpdate":{"execution":{"type":"EXECUTION_TYPE_CANCELED","order":{"id":"one","marketSlug":"btc-hourly-100k","quantity":2,"leavesQuantity":0,"state":"ORDER_STATE_CANCELED"}}}}"#;
        for ev in crate::feeds::parse_pm_private_frame(raw){
            let a=m.on_order_evt(&ev,1200.0);
            assert!(!a.iter().any(|x|matches!(x,MakerAction::HedgeFill{..})), "cancel became a buy");
        }
    }
    #[test]
    fn audit6_unbound_same_slug_must_not_hedge() {
        let mut m=audit_mgr(false);
        let a=m.on_order_evt(&audit_event("other","ORDER_STATE_FILLED",2.0),1100.0);
        assert!(!a.iter().any(|x|matches!(x,MakerAction::HedgeFill{..})));
    }
    #[test]
    fn audit6_overfill_requires_quarantine() {
        let mut m=audit_mgr(true);
        let n=m.quotes["A"].qty;
        let a=m.on_order_evt(&audit_event("one","ORDER_STATE_FILLED",n+2.0),1100.0);
        assert!(!a.iter().any(|x|matches!(x,MakerAction::HedgeFill{fill_qty,..} if *fill_qty>n)));
    }
    #[test]
    fn audit6_cancel_200_missing_terminal_requires_recovery() {
        let mut m=audit_mgr(true);
        m.cancel_all(1200.0,"test");
        m.on_cancel_ack("one",true,1210.0);
        let a=m.on_tick(61*SEC,62000.0);
        assert!(m.paused || m.circuit_broken_why.is_some() || !a.is_empty());
    }
    #[test]
    fn audit6_foreign_snapshot_no_cancel() {
        let mut m=audit_mgr(true);
        let mut ev=audit_event("foreign","ORDER_STATE_NEW",0.0);
        ev.slug="unrelated".into();ev.is_snapshot=true;
        assert!(!m.on_order_evt(&ev,1200.0).iter().any(|x|matches!(x,MakerAction::CancelOrder{..})));
    }
    #[test]
    fn audit6_one_unknown_blocks_new_quotes() {
        let mut m=audit_mgr(false);
        m.on_post_ack("local",None,false,false,false,false,1100.0);
        let mut inp=sample_input("B",0.55,50.0,Some(0.35),Some(0.44),1800*SEC);
        inp.pm_slug="other-market".into();
        assert!(m.on_pair_book(&inp,0,3000.0,||"local2".into()).is_empty());
    }
    #[test]
    fn audit6_fractional_fill_clock() {
        let mut m=audit_mgr(true);
        let mut a=m.on_order_evt(&audit_event("one","ORDER_STATE_PARTIALLY_FILLED",0.25),1100.0);
        for i in 2..=13 {
            let inp=sample_input("A",0.55,50.0,Some(0.35),Some(0.44),1800*SEC);
            a.extend(m.on_pair_book(&inp,i*SEC,i as f64*1000.0,||"unused".into()));
            a.extend(m.on_tick(i*SEC,i as f64*1000.0));
        }
        assert!(m.paused || !a.is_empty(),"partial remained invisible >10s");
    }
    #[test]
    fn audit6_ws_before_ack_conflicting_id() {
        let mut m=audit_mgr(false);
        m.on_order_evt(&audit_event("other","ORDER_STATE_NEW",0.0),1020.0);
        m.on_post_ack("local",Some("one".into()),true,false,false,false,1040.0);
        let a=m.on_order_evt(&audit_event("other","ORDER_STATE_FILLED",2.0),1090.0);
        assert!(!a.iter().any(|x|matches!(x,MakerAction::HedgeFill{..})));
    }
    #[test]
    fn audit6_age_must_not_refresh_on_pm_only_update() {
        let mut m=audit_mgr(true);
        let mut inp=sample_input("A",0.55,50.0,Some(0.35),Some(0.44),1800*SEC);
        inp.k_age_ms=1950.0;
        m.on_pair_book(&inp,2*SEC,2900.0,||"unused".into());
        assert!(!m.on_tick(3*SEC,3100.0).is_empty());
    }

    #[test]
    fn review7_buffer_overflow_preserves_fill_or_halts() {
        let mut m=audit_mgr(false);
        for i in 0..16 {
            m.on_order_evt(&audit_event("one","ORDER_STATE_NEW",0.0),1100.0+i as f64);
        }
        let mut actions=m.on_order_evt(&audit_event("one","ORDER_STATE_FILLED",3.0),1140.0);
        actions.extend(m.on_post_ack("local",Some("one".into()),true,false,false,false,1150.0));
        assert!(m.circuit_broken_why.is_some() || actions.iter().any(|x|matches!(x,MakerAction::HedgeFill{fill_qty,..} if *fill_qty==3.0)), "event 17 vanished");
    }

    #[test]
    fn review7_pre_ack_age_survives_flush() {
        let mut m=audit_mgr(false);
        m.on_order_evt(&audit_event("one","ORDER_STATE_PARTIALLY_FILLED",0.25),1100.0);
        m.on_post_ack("local",Some("one".into()),true,false,false,false,8900.0);
        m.on_tick(11*SEC,11200.0);
        assert!(m.circuit_broken_why.is_some(), "10.1s since partial, only 2.3s since ACK");
    }

    #[test]
    fn review7_terminal_missing_cumulative_must_reconcile() {
        let mut m=audit_mgr(true);
        let raw=br#"{"orderSubscriptionUpdate":{"execution":{"type":"EXECUTION_TYPE_FILL","id":"ex","lastShares":"3","order":{"id":"one","marketSlug":"btc-hourly-100k","quantity":"3","leavesQuantity":"0","state":"ORDER_STATE_FILLED"}}}}"#;
        let mut actions=vec![];
        for e in crate::feeds::parse_pm_private_frame(raw) {actions.extend(m.on_order_evt(&e,1100.0));}
        actions.extend(m.on_order_evt(&audit_event("one","ORDER_STATE_FILLED",3.0),1150.0));
        assert!(m.circuit_broken_why.is_some() || actions.iter().any(|a|matches!(a,MakerAction::HedgeFill{fill_qty,..} if *fill_qty==3.0)), "terminal zero tombstoned verified later cumulative");
    }

    #[test]
    fn review7_conflicting_second_ack_must_halt() {
        let mut m=audit_mgr(true);
        m.on_post_ack("local",Some("other".into()),true,false,false,false,1200.0);
        assert!(m.circuit_broken_why.is_some());
    }

    #[test]
    fn review7_bound_id_wrong_market() {
        let mut m=audit_mgr(true);
        let mut e=audit_event("one","ORDER_STATE_FILLED",3.0);
        e.slug="a-different-contract".into();
        let actions=m.on_order_evt(&e,1100.0);
        assert!(!actions.iter().any(|x|matches!(x,MakerAction::HedgeFill{..})), "wrong market generated hedge");
    }

    #[test]
    fn review7_duplicate_oid_across_parents() {
        let mut m=audit_mgr(true);
        let mut inp=sample_input("B",0.55,50.0,Some(0.35),Some(0.44),1800*SEC);
        inp.pm_slug="other-market".into();
        assert_eq!(m.on_pair_book(&inp,0,3000.0,||"local2".into()).len(),1);
        m.on_post_ack("local2",Some("one".into()),true,false,false,false,3100.0);
        assert!(m.circuit_broken_why.is_some() || m.by_order_id["one"]=="A", "order ID silently reassigned");
    }

    #[test]
    fn review7_unbound_snapshot_at_reconnect() {
        let mut m=audit_mgr(false);
        let mut e=audit_event("one","ORDER_STATE_PARTIALLY_FILLED",1.0);
        e.is_snapshot=true;
        m.on_order_evt(&e,1100.0);
        let actions=m.on_post_ack("local",Some("one".into()),true,false,false,false,1200.0);
        assert!(m.circuit_broken_why.is_some() || actions.iter().any(|a|matches!(a,MakerAction::HedgeFill{..})), "snapshot fill lost after authoritative bind");
    }

    #[test]
    fn review7_last_price_is_not_cumulative_average() {
        let mut m=audit_mgr(true);
        let mut cost=0.0;
        for (i,px) in [(1,0.34),(2,0.36)] {
            let data=serde_json::json!({"orderSubscriptionUpdate":{"execution":{"type":"EXECUTION_TYPE_PARTIAL_FILL","lastPx":{"value":px},"lastShares":"1","order":{"id":"one","marketSlug":"btc-hourly-100k","cumQuantity":i,"quantity":3,"state":"ORDER_STATE_PARTIALLY_FILLED"}}}});
            for e in crate::feeds::parse_pm_private_frame(&serde_json::to_vec(&data).unwrap()){
                for a in m.on_order_evt(&e,1100.0+i as f64) {
                    if let MakerAction::HedgeFill{fill_qty,pm_fill_px,..}=a {cost+=fill_qty*pm_fill_px;}
                }
            }
        }
        assert!(m.circuit_broken_why.is_some() || (cost-0.70).abs()<1e-9,"allocated {cost} expected 0.70");
    }

    #[test]
    fn review7_partial_then_lower_terminal() {
        let mut m=audit_mgr(true);
        m.on_order_evt(&audit_event("one","ORDER_STATE_PARTIALLY_FILLED",1.0),1100.0);
        m.on_order_evt(&audit_event("one","ORDER_STATE_CANCELED",0.0),1200.0);
        assert!(m.circuit_broken_why.is_some() || m.quotes.contains_key("A"), "conflicting total silently finalized");
    }

    #[test]
    fn r8_conflicting_side_cannot_hedge() {
        let mut m = audit_mgr(true);
        let mut e = audit_event("one", "ORDER_STATE_FILLED", 3.0);
        e.order_side = Some("ASK".into());
        let a = m.on_order_evt(&e, 1100.0);
        assert!(m.risk_blocked());
        assert!(!a.iter().any(|a| matches!(a, MakerAction::HedgeFill { .. })));
    }

    #[test]
    fn r8_unwind_uses_remaining_fee_inclusive_budget() {
        let spent = 0.50;
        assert!(spent + MakerManager::unwind_proposal(0.82, 0.32, 1.0) > 1.0);
        assert!(spent + MakerManager::unwind_proposal(0.82, 0.35, 1.0) <= 1.0);
    }

    #[test]
    fn r8_unbound_exposure_and_capacity_halt() {
        let mut m = audit_mgr(false);
        m.on_order_evt(&audit_event("one","ORDER_STATE_PARTIALLY_FILLED",0.1),1100.0);
        m.on_tick(11*SEC,11101.0);
        assert!(m.risk_blocked());
        let mut m = audit_mgr(false);
        for i in 0..65 {
            m.on_order_evt(&audit_event(&i.to_string(),"ORDER_STATE_NEW",0.0),1200.0);
        }
        assert!(m.risk_blocked());
        assert_eq!(m.pending_evts.len(),64);
    }

    fn mk_cfg() -> MakerCfg {
        MakerCfg {
            enabled: true,
            dry_run: true,
            min_edge_pct: 0.02,
            max_order_usd: 2.0,
            max_open_orders: 3,
            max_open_usd: 6.0,
            min_kalshi_depth_mult: 3.0,
            cancel_before_expiry_s: 180.0,
            exclude_15m: true,
        }
    }

    fn sample_input(mid: &str, k_ask: f64, k_sz: f64, pm_bid: Option<f64>, pm_ask: Option<f64>, settle_utc: Ts) -> PairQuoteInput {
        PairQuoteInput {
            match_id: mid.into(),
            pm_slug: "btc-hourly-100k".into(),
            kalshi_ticker: "KXBTCD-26DEC2018-T100000".into(),
            pm_yes: true,
            kalshi_yes: false,
            k_ask,
            k_ask_size: k_sz,
            pm_bid,
            pm_ask,
            k_age_ms: 50.0,
            pm_age_ms: 50.0,
            settle_utc,
        }
    }

    #[test]
    fn target_px_and_max_kalshi_respect_fees_and_tail_bounds() {
        let p = target_pm_maker_px(0.55, 0.02).unwrap();
        assert!(maker_pair_edge(p, 0.55) >= 0.02);
        let mk = max_kalshi_px_for(p, 0.55);
        assert!(p + mk + kalshi_fee(1.0, mk) <= 1.0 + 1e-9);
        // Tail bounds reject <0.10 and >0.90
        assert!(target_pm_maker_px(0.92, 0.02).is_none());
        assert!(target_pm_maker_px(0.02, 0.02).is_none());
    }

    #[test]
    fn refuses_blind_pm_book_and_stale_quotes() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // Missing PM BBO -> refused
        let blind = sample_input("ns|btc-hr", 0.55, 50.0, None, None, settle);
        assert!(mgr.on_pair_book(&blind, now_utc, 1000.0, || "id1".into()).is_empty());
        // Stale Kalshi -> refused
        let mut stale_k = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        stale_k.k_age_ms = 2500.0;
        assert!(mgr.on_pair_book(&stale_k, now_utc, 1000.0, || "id2".into()).is_empty());
        // Stale PM -> refused
        let mut stale_p = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        stale_p.pm_age_ms = 2500.0;
        assert!(mgr.on_pair_book(&stale_p, now_utc, 1000.0, || "id3".into()).is_empty());
    }

    #[test]
    fn penny_improves_pm_bid_instead_of_overpaying_at_target() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // k_ask=0.55 => target_px is ~0.41, but pm_bid is 0.35 and pm_ask is 0.44 => should quote 0.36!
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.35), Some(0.44), settle);
        let acts = mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-penny".into());
        assert_eq!(acts.len(), 1);
        match &acts[0] {
            MakerAction::PostOrder { pm_yes_px, .. } => assert!((*pm_yes_px - 0.36).abs() < 1e-9),
            _ => panic!("expected PostOrder"),
        }
    }

    #[test]
    fn dual_leg_sizing_cap_never_exceeds_2_usd_on_either_leg() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // PM cheap (~0.17), Kalshi expensive (~0.78): worst Kalshi leg caps qty <= 2.
        let inp = sample_input("ns|btc-cheap", 0.78, 50.0, Some(0.16), Some(0.22), settle);
        let acts = mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-cap".into());
        assert_eq!(acts.len(), 1);
        match &acts[0] {
            MakerAction::PostOrder { qty, pm_cost_usd, k_cost_usd, est_cost_usd, .. } => {
                assert!(*qty <= 2.0, "qty={} would breach $2 Kalshi hedge cap!", qty);
                assert!(*pm_cost_usd <= 2.0 + 1e-9);
                assert!(*k_cost_usd <= 2.0 + 1e-9);
                assert!(*est_cost_usd <= 2.0 + 1e-9);
            }
            _ => panic!("expected PostOrder"),
        }
    }

    #[test]
    fn submitting_cancel_on_ack_latches_and_fires_on_ack() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        let acts = mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-sub".into());
        assert_eq!(acts.len(), 1);
        // Kalshi moves up while Submitting -> latches cancel_on_ack
        let moved = sample_input("ns|btc-hr", 0.62, 50.0, Some(0.39), Some(0.45), settle);
        assert!(mgr.on_pair_book(&moved, now_utc, 1100.0, || "unused".into()).is_empty());
        assert!(mgr.quotes["ns|btc-hr"].cancel_on_ack);
        // Ack arrives -> immediately emits CancelOrder
        let ack_acts = mgr.on_post_ack("id-sub", Some("ord-sub".into()), true, false, false, false, 1200.0);
        assert_eq!(ack_acts.len(), 1);
        assert!(matches!(ack_acts[0], MakerAction::CancelOrder { .. }));
    }

    #[test]
    fn ambiguous_post_enters_unknown_and_times_out_to_circuit_breaker() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-unk".into());
        mgr.on_post_ack("id-unk", None, false, false, false, false, 1500.0);
        assert_eq!(mgr.quotes["ns|btc-hr"].state, QuoteState::Unknown);
        // After UNKNOWN_TIMEOUT_MS -> on_tick trips circuit breaker & emits CancelAll
        let acts = mgr.on_tick(now_utc + 35 * SEC, 35_000.0);
        assert!(mgr.circuit_broken_why.is_some());
        assert!(acts.iter().any(|a| matches!(a, MakerAction::CancelAll { .. })));
    }

    #[test]
    fn cancel_ack_retry_exhaustion_trips_circuit_breaker() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-c".into());
        mgr.on_post_ack("id-c", Some("ord-c".into()), true, false, false, false, 1100.0);
        mgr.cancel_all(1200.0, "test");
        for i in 0..MAX_CANCEL_RETRIES {
            let a = mgr.on_cancel_ack("ord-c", false, 1300.0 + (i as f64) * 5000.0);
            assert!(a.is_empty());
        }
        // Next failure exhausts MAX_CANCEL_RETRIES -> circuit breaker + CancelAll
        let esc = mgr.on_cancel_ack("ord-c", false, 30_000.0);
        assert!(mgr.circuit_broken_why.is_some());
        assert!(esc.iter().any(|a| matches!(a, MakerAction::CancelAll { .. })));
    }

    #[test]
    fn error_storm_and_unwind_circuit_breakers_trip() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // 3 consecutive non-post_only 4xx errors trip breaker
        for i in 0..3 {
            let mid = format!("ns|btc-err-{}", i);
            let inp = sample_input(&mid, 0.55, 50.0, Some(0.39), Some(0.45), settle);
            let k = format!("id-e-{}", i);
            mgr.on_pair_book(&inp, now_utc, 1000.0 + i as f64 * 100.0, || k.clone());
            let a = mgr.on_post_ack(&k, None, false, true, false, false, 1050.0 + i as f64 * 100.0);
            if i < 2 {
                assert!(mgr.circuit_broken_why.is_none());
            } else {
                assert!(mgr.circuit_broken_why.is_some());
                assert!(a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
            }
        }
        // Failed unwind immediately trips breaker
        let mut mgr2 = MakerManager::new(mk_cfg(), 100);
        let a = mgr2.record_hedge_outcome(true, true, 5000.0);
        assert!(mgr2.circuit_broken_why.is_some());
        assert!(a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
    }

    #[test]
    fn stale_kalshi_feed_cancels_resting_quote_in_on_tick() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-stale", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-st".into());
        mgr.on_post_ack("id-st", Some("ord-st".into()), true, false, false, false, 1100.0);
        // 2.5s pass with no Kalshi update -> on_tick cancels resting quote
        let acts = mgr.on_tick(now_utc + 3 * SEC, 3500.0);
        assert_eq!(acts.len(), 1);
        assert!(matches!(acts[0], MakerAction::CancelOrder { reason: "kalshi_feed_stale", .. }));
    }

    #[test]
    fn partial_fills_increment_hedge_seq_and_set_cooldown() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-pf".into());
        mgr.on_post_ack("id-pf", Some("ord-pf".into()), true, false, false, false, 1100.0);

        let e1 = PmOrderEvt {
            order_intent: None, order_qty: None,
            order_side: None,
            id: "ord-pf".into(), slug: "btc-hourly-100k".into(), state: "ORDER_STATE_PARTIALLY_FILLED".into(),
            cum_qty: 1.0, leaves_qty: 2.0, avg_px: Some(0.40), last_shares: 1.0, last_px: Some(0.40),
            exec_type: "EXECUTION_TYPE_FILL".into(), is_snapshot: false, reject_reason: None,
        };
        let h1 = mgr.on_order_evt(&e1, 1200.0);
        assert!(matches!(&h1[0], MakerAction::HedgeFill { hedge_seq: 1, fill_qty, .. } if (*fill_qty - 1.0).abs() < 1e-9));

        let e2 = PmOrderEvt { state: "ORDER_STATE_FILLED".into(), cum_qty: 2.5, leaves_qty: 0.0, ..e1 };
        let h2 = mgr.on_order_evt(&e2, 1300.0);
        assert_eq!(h2.len(), 2);
        assert!(matches!(&h2[0], MakerAction::HedgeFill { hedge_seq: 2, fill_qty, .. } if (*fill_qty - 1.0).abs() < 1e-9));
        assert!(matches!(&h2[1], MakerAction::UnwindSublot { qty, pm_fill_px, .. } if (*qty - 0.5).abs() < 1e-9 && (*pm_fill_px - 0.40).abs() < 1e-9));
        // Cooldown blocks immediate re-quote
        assert!(mgr.on_pair_book(&inp, now_utc, 5000.0, || "id-cool".into()).is_empty());
    }

    #[test]
    fn p0_terminal_tombstone_ignores_delayed_replay() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-tomb", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-t".into());
        mgr.on_post_ack("id-t", Some("ord-t".into()), true, false, false, false, 1050.0);
        let cancel_ev = PmOrderEvt {
            order_intent: None, order_qty: None,
            order_side: None,
            id: "ord-t".into(), slug: "btc-hourly-100k".into(), state: "ORDER_STATE_CANCELED".into(),
            cum_qty: 0.0, leaves_qty: 0.0, avg_px: None, last_shares: 0.0, last_px: None,
            exec_type: "EXECUTION_TYPE_CANCELED".into(), is_snapshot: false, reject_reason: None,
        };
        assert!(mgr.on_order_evt(&cancel_ev, 1100.0).is_empty());
        assert!(mgr.terminal_orders.contains("ord-t"));
        // Delayed replay for a tombstoned order_id is never re-bound or hedged (R9: it trips the full breaker and
        // books the excess as unhedged exposure instead of being silently ignored).
        let replay = PmOrderEvt { state: "ORDER_STATE_FILLED".into(), cum_qty: 2.0, avg_px: Some(0.40), ..cancel_ev };
        let acts = mgr.on_order_evt(&replay, 1200.0);
        assert!(!acts.iter().any(|a| matches!(a, MakerAction::HedgeFill { .. })));
        assert!(acts.iter().any(|a| matches!(a, MakerAction::RecordUnhedged { qty, .. } if (*qty - 2.0).abs() < 1e-9)), "{acts:?}");
        assert!(mgr.paused && mgr.circuit_broken_why.is_some());
        assert!(!mgr.by_order_id.contains_key("ord-t"));
    }

    #[test]
    fn p0_buffered_ws_fill_flushes_on_matching_post_ack() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-buf", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-b".into());
        let early_fill = PmOrderEvt {
            order_intent: None, order_qty: None,
            order_side: None,
            id: "ord-b".into(), slug: "btc-hourly-100k".into(), state: "ORDER_STATE_FILLED".into(),
            cum_qty: 2.0, leaves_qty: 0.0, avg_px: Some(0.40), last_shares: 2.0, last_px: Some(0.40),
            exec_type: "EXECUTION_TYPE_FILL".into(), is_snapshot: false, reject_reason: None,
        };
        // Unbound WS fill must NOT hedge before authoritative ack.
        assert!(mgr.on_order_evt(&early_fill, 1020.0).is_empty());
        // Once authoritative ack binds "ord-b", buffered fill flushes and hedges cleanly.
        let acts = mgr.on_post_ack("id-b", Some("ord-b".into()), true, false, false, false, 1040.0);
        assert!(acts.iter().any(|x| matches!(x, MakerAction::HedgeFill { fill_qty, .. } if (*fill_qty - 2.0).abs() < 1e-9)));
    }

    #[test]
    fn p0_fractional_fill_cancels_at_8s_and_breaks_at_10s() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-frac", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-f".into());
        mgr.on_post_ack("id-f", Some("ord-f".into()), true, false, false, false, 1050.0);
        let frac = PmOrderEvt {
            order_intent: None, order_qty: None,
            order_side: None,
            id: "ord-f".into(), slug: "btc-hourly-100k".into(), state: "ORDER_STATE_PARTIALLY_FILLED".into(),
            cum_qty: 0.25, leaves_qty: 2.75, avg_px: Some(0.40), last_shares: 0.25, last_px: Some(0.40),
            exec_type: "EXECUTION_TYPE_FILL".into(), is_snapshot: false, reject_reason: None,
        };
        assert!(mgr.on_order_evt(&frac, 1100.0).is_empty());
        // Keep Kalshi fresh, advance to +8.1s -> must emit CancelOrder to force terminal sublot unwind.
        let mut fresh = inp.clone();
        fresh.k_age_ms = 50.0;
        mgr.on_pair_book(&fresh, now_utc + 9 * SEC, 9200.0, || "unused".into());
        let a8 = mgr.on_tick(now_utc + 9 * SEC, 9200.0);
        assert!(a8.iter().any(|x| matches!(x, MakerAction::CancelOrder { reason: "fractional_unhedged_sla", .. })));
        // Advance past 10s with residual still open -> must trip circuit breaker.
        let _ = mgr.on_tick(now_utc + 11 * SEC, 11200.0);
        assert!(mgr.circuit_broken_why.is_some());
    }

    // ---- R11: Polymarket US intent mapping for maker quotes (live NO-side ASK frames carry ORDER_INTENT_SELL_LONG) ----
    #[test]
    fn r11_side_matches_all_four_intents() {
        let yes_ok = ["ORDER_INTENT_BUY_LONG", "ORDER_INTENT_SELL_SHORT", "buy_long", "sell_short"];
        let no_ok = ["ORDER_INTENT_BUY_SHORT", "ORDER_INTENT_SELL_LONG", "buy_short", " sell_long "];
        for i in yes_ok {
            assert!(side_matches(None, Some(i), true), "{i} is a YES-side intent");
            assert!(!side_matches(None, Some(i), false), "{i} must not match a NO quote");
        }
        for i in no_ok {
            assert!(side_matches(None, Some(i), false), "{i} is a NO-side intent");
            assert!(!side_matches(None, Some(i), true), "{i} must not match a YES quote");
        }
        // Side + intent agreement on each posted side.
        for (side, intent, yes) in [
            ("BID", "ORDER_INTENT_BUY_LONG", true), ("ORDER_SIDE_BUY", "ORDER_INTENT_BUY_LONG", true),
            ("BID", "ORDER_INTENT_SELL_SHORT", true), ("ORDER_SIDE_BUY", "ORDER_INTENT_SELL_SHORT", true),
            ("ASK", "ORDER_INTENT_SELL_LONG", false), ("ORDER_SIDE_SELL", "ORDER_INTENT_SELL_LONG", false),
            ("ASK", "ORDER_INTENT_BUY_SHORT", false), ("ORDER_SIDE_BUY", "ORDER_INTENT_BUY_SHORT", false),
        ] {
            assert!(side_matches(Some(side), Some(intent), yes), "side={side} intent={intent} yes={yes}");
            assert!(!side_matches(Some(side), Some(intent), !yes), "wrong posted side: side={side} intent={intent}");
        }
        // Unknown intents / sides still mismatch; side-only frames keep the BID/BUY = YES, ASK/SELL = NO rule.
        for bad in ["ORDER_INTENT_UNDEFINED", "ORDER_INTENT_", "LONG", "SELL"] {
            assert!(!side_matches(None, Some(bad), true) && !side_matches(None, Some(bad), false), "{bad}");
        }
        assert!(!side_matches(Some("ORDER_SIDE_UNDEFINED"), Some("ORDER_INTENT_SELL_LONG"), false));
        assert!(side_matches(Some("BID"), None, true) && !side_matches(Some("BID"), None, false));
        assert!(side_matches(Some("ASK"), None, false) && !side_matches(Some("ASK"), None, true));
        // Contradictory BUY_LONG + SELL/ASK still mismatches (unchanged R8 rule).
        assert!(!side_matches(Some("ASK"), Some("ORDER_INTENT_BUY_LONG"), true));
    }

    fn r11_mgr(pm_yes: bool) -> MakerManager {
        let mut m = MakerManager::new(mk_cfg(), 100);
        m.on_private_ws_connected();
        let mut i = sample_input("A", 0.55, 50.0, Some(0.35), Some(0.44), 1800 * SEC);
        i.pm_yes = pm_yes;
        i.kalshi_yes = !pm_yes;
        assert_eq!(m.on_pair_book(&i, 0, 1000.0, || "local".into()).len(), 1);
        m.on_post_ack("local", Some("one".into()), true, false, false, false, 1010.0);
        assert_eq!(m.quotes["A"].pm_yes, pm_yes);
        m
    }

    /// Replay of the live R10 failure: a NO-side ASK quote's private WS frame carries side ASK + SELL_LONG.
    #[test]
    fn r11_no_side_ask_sell_long_frame_stays_bound() {
        for side in ["ASK", "ORDER_SIDE_SELL"] {
            let mut m = r11_mgr(false);
            let raw = format!(r#"{{"orderSubscriptionUpdate":{{"execution":{{"type":"EXECUTION_TYPE_NEW","order":{{"id":"one","marketSlug":"btc-hourly-100k","side":"{side}","intent":"ORDER_INTENT_SELL_LONG","quantity":2,"leavesQuantity":2,"cumQuantity":0,"state":"ORDER_STATE_NEW"}}}}}}}}"#);
            let evs = crate::feeds::parse_pm_private_frame(raw.as_bytes());
            assert_eq!(evs.len(), 1);
            assert_eq!(evs[0].order_intent.as_deref(), Some("ORDER_INTENT_SELL_LONG"));
            let a = m.on_order_evt(&evs[0], 1060.0);
            assert!(m.circuit_broken_why.is_none(), "side={side}: {:?} {a:?}", m.circuit_broken_why);
            assert!(!m.paused && m.quotes.contains_key("A"), "NO quote must stay bound (side={side})");
            assert!(!a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
            // A later partial fill on the same NO quote still hedges.
            let fill = format!(r#"{{"orderSubscriptionUpdate":{{"execution":{{"type":"EXECUTION_TYPE_PARTIAL_FILL","order":{{"id":"one","marketSlug":"btc-hourly-100k","side":"{side}","intent":"ORDER_INTENT_SELL_LONG","quantity":2,"leavesQuantity":1,"cumQuantity":1,"state":"ORDER_STATE_PARTIALLY_FILLED","avgPx":{{"value":"0.60"}}}}}}}}}}"#);
            let fevs = crate::feeds::parse_pm_private_frame(fill.as_bytes());
            assert_eq!(fevs.len(), 1);
            let a = m.on_order_evt(&fevs[0], 1200.0);
            assert!(m.circuit_broken_why.is_none(), "{:?}", m.circuit_broken_why);
            assert!(a.iter().any(|x| matches!(x, MakerAction::HedgeFill { .. })), "fill must hedge: {a:?}");
        }
    }

    /// Genuine wrong-side / wrong-market frames still trip bound_order_market_mismatch and quarantine.
    #[test]
    fn r11_genuine_mismatch_still_quarantines() {
        let cases: [(bool, &str, &str, &str); 6] = [
            (true, "btc-hourly-100k", "ASK", "ORDER_INTENT_SELL_LONG"),   // NO-side intent on our YES quote
            (true, "btc-hourly-100k", "BID", "ORDER_INTENT_BUY_SHORT"),
            (false, "btc-hourly-100k", "BID", "ORDER_INTENT_BUY_LONG"),   // YES-side intent on our NO quote
            (false, "btc-hourly-100k", "BID", "ORDER_INTENT_SELL_SHORT"),
            (false, "other-market", "ASK", "ORDER_INTENT_SELL_LONG"),     // right intent, wrong market
            (true, "other-market", "BID", "ORDER_INTENT_BUY_LONG"),
        ];
        for (yes, slug, side, intent) in cases {
            let mut m = r11_mgr(yes);
            let raw = format!(r#"{{"orderSubscriptionUpdate":{{"execution":{{"type":"EXECUTION_TYPE_NEW","order":{{"id":"one","marketSlug":"{slug}","side":"{side}","intent":"{intent}","quantity":2,"leavesQuantity":2,"cumQuantity":0,"state":"ORDER_STATE_NEW"}}}}}}}}"#);
            let evs = crate::feeds::parse_pm_private_frame(raw.as_bytes());
            assert_eq!(evs.len(), 1);
            let a = m.on_order_evt(&evs[0], 1060.0);
            assert_eq!(m.circuit_broken_why.as_deref(), Some("bound_order_market_mismatch"), "yes={yes} slug={slug} {side} {intent}");
            assert!(m.paused && a.iter().any(|x| matches!(x, MakerAction::CancelAll { .. })));
        }
    }

    #[test]
    fn r12_clamp_kalshi_hedge_px_prevents_collar_error_on_favorable_move() {
        // Exact 4:27:26 AM ET live scenario: YES hedge ceiling 0.87, Kalshi YES ask improved to 0.83
        let px = MakerManager::clamp_kalshi_hedge_px(0.87, true, Some(0.81), Some(0.83), 3);
        assert!((px - 0.86).abs() < 1e-9, "got {px}");
        // Verify clamped price passes risk::collar
        let mut cfg = crate::config::VenueCfg::default();
        cfg.collar_ticks = 3;
        let bbo = crate::risk::Bbo { bid: Some(0.81), ask: Some(0.83), ts: Some(100.0) };
        assert!(crate::risk::collar(&cfg, Some(&bbo), crate::risk::Act::Buy, true, px, 0.01, 100.0).is_ok());

        // YES ask within collar: unchanged
        let px2 = MakerManager::clamp_kalshi_hedge_px(0.87, true, Some(0.84), Some(0.85), 3);
        assert!((px2 - 0.87).abs() < 1e-9, "got {px2}");

        // NO hedge (kalshi_yes=false): ceiling 0.17, YES bid improved to 0.89 (NO ask = 0.11 -> cap 0.14)
        let no_px = MakerManager::clamp_kalshi_hedge_px(0.17, false, Some(0.89), Some(0.91), 3);
        assert!((no_px - 0.14).abs() < 1e-9, "got {no_px}");
        let yes_eq = 1.0 - no_px;
        let bbo_no = crate::risk::Bbo { bid: Some(0.89), ask: Some(0.91), ts: Some(100.0) };
        assert!(crate::risk::collar(&cfg, Some(&bbo_no), crate::risk::Act::Buy, false, yes_eq, 0.01, 100.0).is_ok());

        // Missing BBO: falls back to max_kalshi_px unchanged
        let px_none = MakerManager::clamp_kalshi_hedge_px(0.87, true, None, None, 3);
        assert!((px_none - 0.87).abs() < 1e-9);
    }

    #[test]
    fn r12_cancel_before_unwind_cancels_resting_partial_fill_once() {
        let mut m = audit_mgr(true);
        // Simulate partial fill (1 of 3) leaving quote Resting
        let acts = m.on_order_evt(&audit_event("one", "ORDER_STATE_PARTIALLY_FILLED", 1.0), 1100.0);
        assert!(acts.iter().any(|a| matches!(a, MakerAction::HedgeFill { .. })));
        let c1 = m.cancel_before_unwind("one", 1150.0);
        assert!(matches!(c1, Some(MakerAction::CancelOrder { ref order_id, reason: "partial_fill_unwind_smp", .. }) if order_id == "one"));
        // Calling a second time is a no-op (already Canceling)
        assert!(m.cancel_before_unwind("one", 1160.0).is_none());
    }
    #[test]
    fn r13_unwind_ws_bbo_staleness_and_step_price() {
        // YES fill at 0.88: WS bid 0.90 is provably stale (above hit bid)
        assert!(MakerManager::unwind_ws_bbo_is_stale(Some(0.90), Some(0.92), true, 0.88));
        // YES fill at 0.88: WS bid 0.88 or 0.86 is fresh
        assert!(!MakerManager::unwind_ws_bbo_is_stale(Some(0.88), Some(0.90), true, 0.88));
        assert!(!MakerManager::unwind_ws_bbo_is_stale(Some(0.86), Some(0.89), true, 0.88));
        // Missing bid is stale
        assert!(MakerManager::unwind_ws_bbo_is_stale(None, Some(0.90), true, 0.88));
        // NO fill at 0.12 (YES ask 0.88): WS YES ask 0.85 => NO sell bid 0.15 > 0.12 => stale
        assert!(MakerManager::unwind_ws_bbo_is_stale(Some(0.83), Some(0.85), false, 0.12));
        // NO fill at 0.12: WS YES ask 0.89 => NO sell bid 0.11 <= 0.12 => fresh
        assert!(!MakerManager::unwind_ws_bbo_is_stale(Some(0.87), Some(0.89), false, 0.12));

        // Step price rounds cleanly to 0.01 and caps slip at collar_ticks
        let p1 = MakerManager::unwind_step_price(Some(0.85), Some(0.87), true, 0.88, 0.01, 3);
        assert!((p1 - 0.84).abs() < 1e-9, "got {p1}");
        let p2 = MakerManager::unwind_step_price(Some(0.85), Some(0.87), true, 0.88, 0.05, 3);
        assert!((p2 - 0.80).abs() < 1e-9, "r22: emergency unwind slip is no longer capped at collar_ticks=3, got {p2}");
        // Fallback when BBO missing
        let p3 = MakerManager::unwind_step_price(None, None, true, 0.88, 0.02, 3);
        assert!((p3 - 0.84).abs() < 1e-9, "got {p3}");
    }

    #[test]
    fn r13_stats_hedged_fills_only_counts_clean_hedges() {
        let mut mgr = MakerManager::new(MakerCfg::default(), 100);
        assert_eq!(mgr.stats_hedged_fills, 0);
        // Unwound fill does NOT increment stats_hedged_fills
        let _ = mgr.record_hedge_outcome(true, false, 1000.0);
        assert_eq!(mgr.stats_hedged_fills, 0);
        // Failed unwind does NOT increment stats_hedged_fills
        let _ = mgr.record_hedge_outcome(true, true, 2000.0);
        assert_eq!(mgr.stats_hedged_fills, 0);
        // Clean hedge DOES increment stats_hedged_fills
        let mut mgr2 = MakerManager::new(MakerCfg::default(), 100);
        let _ = mgr2.record_hedge_outcome(false, false, 3000.0);
        assert_eq!(mgr2.stats_hedged_fills, 1);
    }

    #[test]
    fn r16_ws_reconnect_reconciles_missed_cancel_via_verify_without_breaker() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|eth-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        let acts = mgr.on_pair_book(&inp, now_utc, 1_000.0, || "id-r16".into());
        assert_eq!(acts.len(), 1);
        mgr.on_post_ack("id-r16", Some("ord-r16".into()), true, false, false, false, 1_050.0);

        // Private WS drops -> quote enters Canceling, REST cancel fires while WS is down
        let disc = mgr.on_private_ws_disconnected(2_000.0);
        assert!(disc.iter().any(|a| matches!(a, MakerAction::CancelOrder { reason: "private_ws_disconnected", .. })));
        assert_eq!(mgr.quotes["ns|eth-hr"].state, QuoteState::Canceling);

        // Private WS reconnects 1.1s later; reconnect snapshot omits already-canceled order
        mgr.on_private_ws_connected();
        assert!(mgr.on_tick(now_utc, 4_500.0).is_empty(), "should wait until CANCEL_VERIFY_DELAY_MS");

        // At +3.0s, on_tick transitions Canceling -> Verifying and emits VerifyOrder
        let v_acts = mgr.on_tick(now_utc, 5_000.0);
        assert_eq!(v_acts.len(), 1);
        assert!(matches!(&v_acts[0], MakerAction::VerifyOrder { order_id, .. } if order_id == "ord-r16"));
        assert_eq!(mgr.quotes["ns|eth-hr"].state, QuoteState::Verifying);

        // Authoritative GET /v1/order/{id} confirms ORDER_STATE_CANCELED with cum_qty=0.0
        let proof = PmOrderEvt {
            id: "ord-r16".into(),
            slug: inp.pm_slug.clone(),
            state: "ORDER_STATE_CANCELED".into(),
            cum_qty: 0.0,
            leaves_qty: 0.0,
            last_shares: 0.0,
            last_px: None,
            avg_px: None,
            order_qty: None,
            order_side: Some("BUY".into()),
            order_intent: Some("ORDER_INTENT_BUY_LONG".into()),
            exec_type: "EXECUTION_TYPE_CANCELED".into(),
            is_snapshot: false,
            reject_reason: None,
        };
        let res_acts = mgr.on_verify_result("ord-r16", Ok(proof), 5_060.0);
        assert!(res_acts.is_empty());
        assert!(mgr.circuit_broken_why.is_none(), "clean verify must not trip breaker");
        assert!(!mgr.paused);
        assert!(mgr.quotes.is_empty(), "quote must be retired cleanly");
        let mut retired = Vec::new();
        assert!(mgr.drain_settled_intents(5_070.0, |k, o| { retired.push((k.to_string(), o.to_string())); true }).is_empty());
        assert_eq!(retired, vec![("id-r16".to_string(), "ord-r16".to_string())]);
    }

    #[test]
    fn r16_ws_reconnect_verify_unreported_fill_fails_closed() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|eth-fill", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1_000.0, || "id-r16f".into());
        mgr.on_post_ack("id-r16f", Some("ord-r16f".into()), true, false, false, false, 1_050.0);
        mgr.on_private_ws_disconnected(2_000.0);
        mgr.on_private_ws_connected();
        let v_acts = mgr.on_tick(now_utc, 5_000.0);
        assert!(matches!(&v_acts[0], MakerAction::VerifyOrder { order_id, .. } if order_id == "ord-r16f"));

        // Authoritative GET reports an unreported fill during the disconnect -> fail closed!
        let proof = PmOrderEvt {
            id: "ord-r16f".into(),
            slug: inp.pm_slug.clone(),
            state: "ORDER_STATE_CANCELED".into(),
            cum_qty: 1.0,
            leaves_qty: 0.0,
            last_shares: 0.0,
            last_px: None,
            avg_px: None,
            order_qty: None,
            order_side: Some("BUY".into()),
            order_intent: Some("ORDER_INTENT_BUY_LONG".into()),
            exec_type: "EXECUTION_TYPE_CANCELED".into(),
            is_snapshot: false,
            reject_reason: None,
        };
        let res_acts = mgr.on_verify_result("ord-r16f", Ok(proof), 5_060.0);
        assert!(mgr.circuit_broken_why.as_deref().is_some_and(|w| w.contains("verify_found_unreported_fill")));
        assert!(mgr.paused);
        assert!(res_acts.iter().any(|a| matches!(a, MakerAction::RecordUnhedged { qty, .. } if (*qty - 1.0).abs() < 1e-9)));
    }

    #[test]
    fn r16_ws_stays_disconnected_still_trips_cancel_terminal_timeout() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|eth-disc", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1_000.0, || "id-r16d".into());
        mgr.on_post_ack("id-r16d", Some("ord-r16d".into()), true, false, false, false, 1_050.0);
        mgr.on_private_ws_disconnected(2_000.0);

        // WS stays down: at +3.5s, must NOT emit VerifyOrder
        assert!(mgr.on_tick(now_utc, 5_500.0).is_empty());
        assert_eq!(mgr.quotes["ns|eth-disc"].state, QuoteState::Canceling);

        // At +15.1s, must still trip cancel_terminal_timeout
        let t_acts = mgr.on_tick(now_utc, 17_100.0);
        assert!(mgr.circuit_broken_why.as_deref().is_some_and(|w| w.contains("cancel_terminal_timeout")));
        assert!(t_acts.iter().any(|a| matches!(a, MakerAction::CancelAll { .. })));
    }


    // ---------------- r17 regression tests ----------------
    fn r17_evt(id: &str, slug: &str, state: &str, cum: f64, leaves: f64, px: f64) -> PmOrderEvt {
        PmOrderEvt { order_intent: None, order_qty: None, order_side: None, id: id.into(), slug: slug.into(), state: state.into(),
            cum_qty: cum, leaves_qty: leaves, avg_px: Some(px), last_shares: 1.0, last_px: Some(px),
            exec_type: "EXECUTION_TYPE_PARTIAL_FILL".into(), is_snapshot: false, reject_reason: None }
    }

    #[test]
    fn r17_cancel_cooldown_is_25s() {
        assert_eq!(COOLDOWN_CANCEL_MS, 25_000.0);
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        assert_eq!(mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-cd".into()).len(), 1);
        mgr.on_post_ack("id-cd", Some("ord-cd".into()), true, false, false, false, 1100.0);
        let c = mgr.on_order_evt(&r17_evt("ord-cd", "btc-hourly-100k", "ORDER_STATE_CANCELED", 0.0, 0.0, 0.40), 1500.0);
        let _ = c;
        assert!(!mgr.quotes.contains_key("ns|btc-hr"), "cancel should retire quote");
        // 10 s after cancel: still cooling down (old 5 s cooldown would have re-quoted)
        assert!(mgr.on_pair_book(&inp, now_utc, 11_500.0, || "id-cd2".into()).is_empty());
        // after 25 s: may re-quote
        assert_eq!(mgr.on_pair_book(&inp, now_utc, 26_600.0, || "id-cd3".into()).len(), 1);
    }

    #[test]
    fn r17_depth_mult_floor_is_2x() {
        let mut cfg = mk_cfg();
        cfg.min_kalshi_depth_mult = 1.25; // live config value
        let mut mgr = MakerManager::new(cfg, 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // Kalshi depth 3: floor(3 / 1.25) = 2, floor(3 / 2.0) = 1
        let inp = sample_input("ns|btc-hr", 0.55, 3.0, Some(0.39), Some(0.45), settle);
        let a = mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-dm".into());
        assert!(matches!(&a[0], MakerAction::PostOrder { qty, .. } if (*qty - 1.0).abs() < 1e-9), "{:?}", a);
    }

    #[test]
    fn r17_hourly_cancel_lead_360s_15m_unchanged() {
        let now_utc = 1_700_000_000 * SEC;
        // hourly strike 300 s from settlement: inside the new 360 s lead -> no new quote
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let hr = sample_input("ns|btc|2026-12-20T16:00:00Z|ge|46500", 0.55, 50.0, Some(0.39), Some(0.45), now_utc + 300 * SEC);
        assert!(mgr.on_pair_book(&hr, now_utc, 1000.0, || "id-hr".into()).is_empty());
        // hourly strike 400 s out: allowed
        let hr2 = sample_input("ns|btc|2026-12-20T16:00:00Z|ge|46600", 0.55, 50.0, Some(0.39), Some(0.45), now_utc + 400 * SEC);
        assert_eq!(mgr.on_pair_book(&hr2, now_utc, 1000.0, || "id-hr2".into()).len(), 1);
        mgr.on_post_ack("id-hr2", Some("ord-hr2".into()), true, false, false, false, 1100.0);
        // resting hourly quote is pulled by on_tick at T-300 s
        mgr.refresh_kalshi_liveness(2000.0, |_| true);
        let acts = mgr.on_tick(now_utc + 100 * SEC, 2000.0); // hr2 now 300 s from settlement
        assert!(acts.iter().any(|x| matches!(x, MakerAction::CancelOrder { reason: "expiry_cutoff", .. })), "{:?}", acts);
        // 15m keeps the configured 180 s lead: 300 s out is allowed
        let mut cfg = mk_cfg();
        cfg.exclude_15m = false;
        let mut m15 = MakerManager::new(cfg, 100);
        m15.on_private_ws_connected();
        let m = sample_input("ns|btc|2026-12-20T16:00:00Z|updown15m", 0.55, 50.0, Some(0.39), Some(0.45), now_utc + 300 * SEC);
        assert_eq!(m15.on_pair_book(&m, now_utc, 1000.0, || "id-15".into()).len(), 1);
    }

    #[test]
    fn r17_live_connection_keeps_quiet_strike_but_dead_feed_cancels() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-quiet", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-q".into());
        mgr.on_post_ack("id-q", Some("ord-q".into()), true, false, false, false, 1100.0);
        // 5 s with no per-market delta, but the connection is live and the book seq_ok
        for t in [2000.0, 3000.0, 4000.0, 5000.0, 6000.0] {
            mgr.refresh_kalshi_liveness(t, |_| true);
            let a = mgr.on_tick(now_utc, t);
            assert!(!a.iter().any(|x| matches!(x, MakerAction::CancelOrder { reason: "kalshi_feed_stale", .. })), "quiet strike cancelled at {}", t);
        }
        // connection goes silent: no refresh, stale cancel after 2 s
        mgr.refresh_kalshi_liveness(6500.0, |_| false);
        let a = mgr.on_tick(now_utc, 8500.0);
        assert!(a.iter().any(|x| matches!(x, MakerAction::CancelOrder { reason: "kalshi_feed_stale", .. })));
    }

    #[test]
    fn r17_buffered_burst_fills_coalesce_into_one_hedge() {
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        let posted = mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-b".into());
        let qty = match &posted[0] { MakerAction::PostOrder { qty, .. } => *qty, o => panic!("{:?}", o) };
        assert!(qty >= 3.0, "need a 3-lot quote, got {}", qty);
        mgr.on_post_ack("id-b", Some("ord-b".into()), true, false, false, false, 1100.0);
        mgr.begin_fill_batch();
        let mut out = Vec::new();
        for (i, cum) in [1.0, 2.0].iter().enumerate() {
            let a = mgr.on_order_evt(&r17_evt("ord-b", "btc-hourly-100k", "ORDER_STATE_PARTIALLY_FILLED", *cum, qty - *cum, 0.40), 1200.0 + i as f64);
            out.extend(mgr.batch_filter(a));
        }
        let a = mgr.on_order_evt(&r17_evt("ord-b", "btc-hourly-100k", "ORDER_STATE_FILLED", qty, 0.0, 0.40), 1203.0);
        out.extend(mgr.batch_filter(a));
        assert!(!out.iter().any(|x| matches!(x, MakerAction::HedgeFill { .. })), "hedges held until flush");
        out.extend(mgr.end_fill_batch());
        let hedges: Vec<_> = out.iter().filter_map(|x| match x { MakerAction::HedgeFill { fill_qty, pm_fill_px, .. } => Some((*fill_qty, *pm_fill_px)), _ => None }).collect();
        assert_eq!(hedges.len(), 1, "{:?}", out);
        assert!((hedges[0].0 - qty).abs() < 1e-9);
        assert!((hedges[0].1 - 0.40).abs() < 1e-6);
        let q = mgr.quotes.get("ns|btc-hr");
        assert!(q.map_or(true, |q| (q.hedged_qty - qty).abs() < 1e-9 && (q.cum_filled_qty - qty).abs() < 1e-9));
        // duplicate replay after the batch hedges nothing
        let dup = mgr.on_order_evt(&r17_evt("ord-b", "btc-hourly-100k", "ORDER_STATE_FILLED", qty, 0.0, 0.40), 1300.0);
        assert!(!dup.iter().any(|x| matches!(x, MakerAction::HedgeFill { .. })));
    }

    #[test]
    fn r17_coalesce_keeps_distinct_orders_separate() {
        let mk = |id: &str, q: f64, px: f64, m: f64, s: u32| MakerAction::HedgeFill { match_id: "m".into(), pm_slug: "s".into(), pm_yes: true,
            kalshi_ticker: "k".into(), kalshi_yes: false, fill_qty: q, pm_fill_px: px, max_kalshi_px: m, pm_order_id: id.into(), hedge_seq: s };
        let out = coalesce_hedge_fills(vec![mk("a", 1.0, 0.40, 0.58, 1), mk("b", 1.0, 0.30, 0.68, 1), mk("a", 2.0, 0.43, 0.55, 2)]);
        assert_eq!(out.len(), 2);
        assert!(matches!(&out[0], MakerAction::HedgeFill { pm_order_id, fill_qty, pm_fill_px, max_kalshi_px, hedge_seq, .. }
            if pm_order_id == "a" && (*fill_qty - 3.0).abs() < 1e-9 && (*pm_fill_px - 0.42).abs() < 1e-9 && (*max_kalshi_px - 0.55).abs() < 1e-9 && *hedge_seq == 2));
        assert!(matches!(&out[1], MakerAction::HedgeFill { pm_order_id, fill_qty, .. } if pm_order_id == "b" && (*fill_qty - 1.0).abs() < 1e-9));
    }

    #[test]
    fn r21_fractional_residual_is_floored_never_sells_paired_pm() {
        // r21 (replaces the r17 round-up rule): 1 PM filled, 0.59 Kalshi hedged -> 0.41 unmatched. Rounding up sold
        // the whole paired PM contract and left 0.59 naked on Kalshi; flooring sells 0 and keeps the pair intact.
        assert_eq!(MakerManager::pm_unwind_qty(1.0 - 0.59, 1.0), 0.0);
        assert_eq!(MakerManager::pm_unwind_qty(1.0 - 0.01, 1.0), 0.0);
        // whole remainders are unchanged (fully unhedged contracts still unwind)
        assert!((MakerManager::pm_unwind_qty(1.0, 1.0) - 1.0).abs() < 1e-9);
        assert!((MakerManager::pm_unwind_qty(2.0, 3.0) - 2.0).abs() < 1e-9);
        assert_eq!(MakerManager::pm_unwind_qty(0.0, 1.0), 0.0);
        // 1.41 unmatched of 2 -> sell only the 1 fully unhedged contract
        assert!((MakerManager::pm_unwind_qty(1.41, 2.0) - 1.0).abs() < 1e-9);
        // float noise just under a whole contract still counts as whole
        assert!((MakerManager::pm_unwind_qty(0.9999999, 1.0) - 1.0).abs() < 1e-9);
        // never more than the unmatched remainder (so never paired inventory) and never more than the fill
        for (rem, fill) in [(0.41, 1.0), (1.41, 2.0), (2.7, 3.0), (3.0, 2.0), (0.99, 5.0)] {
            let q = MakerManager::pm_unwind_qty(rem, fill);
            assert!(q <= rem + 1e-6 && q <= fill + 1e-9, "rem={rem} fill={fill} q={q}");
            assert!((q - q.round()).abs() < 1e-9, "whole PM increments only");
        }
    }

    #[test]
    fn r21_missing_kalshi_book_cancels_resting_quote_and_never_posts() {
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        // missing / !seq_ok book or no ask is fed as k_ask 1.0, size 0 (age: live shard 0, dead book 999_999)
        let gone = |age: f64| { let mut i = sample_input("ns|btc-hr", 1.0, 0.0, Some(0.39), Some(0.45), settle); i.k_age_ms = age; i };
        // never posts
        let mut fresh = MakerManager::new(mk_cfg(), 100);
        fresh.on_private_ws_connected();
        assert!(fresh.on_pair_book(&gone(0.0), now_utc, 1000.0, || "x".into()).is_empty());
        assert!(fresh.on_pair_book(&gone(999_999.0), now_utc, 1000.0, || "x".into()).is_empty());
        // size 0 at a real price also never posts
        assert!(fresh.on_pair_book(&sample_input("ns|btc-hr", 0.55, 0.0, Some(0.39), Some(0.45), settle), now_utc, 1000.0, || "x".into()).is_empty());
        assert!(fresh.quotes.is_empty());
        // resting quote -> immediate cancel (book present but no hedge-side ask: kalshi_book_unavailable)
        let mut mgr = MakerManager::new(mk_cfg(), 100);
        mgr.on_private_ws_connected();
        let ok = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        assert_eq!(mgr.on_pair_book(&ok, now_utc, 1000.0, || "id-r21".into()).len(), 1);
        mgr.on_post_ack("id-r21", Some("ord-r21".into()), true, false, false, false, 1100.0);
        let a = mgr.on_pair_book(&gone(0.0), now_utc, 1200.0, || "unused".into());
        assert!(matches!(&a[..], [MakerAction::CancelOrder { order_id, reason, .. }] if order_id == "ord-r21" && *reason == "kalshi_book_unavailable"), "{:?}", a);
        assert_eq!(mgr.quotes["ns|btc-hr"].state, QuoteState::Canceling);
        // dead / !seq_ok book on a resting quote also cancels at once (stale feed path)
        let mut mgr2 = MakerManager::new(mk_cfg(), 100);
        mgr2.on_private_ws_connected();
        assert_eq!(mgr2.on_pair_book(&ok, now_utc, 1000.0, || "id-r21b".into()).len(), 1);
        mgr2.on_post_ack("id-r21b", Some("ord-r21b".into()), true, false, false, false, 1100.0);
        let a = mgr2.on_pair_book(&gone(999_999.0), now_utc, 1200.0, || "unused".into());
        assert!(matches!(&a[..], [MakerAction::CancelOrder { order_id, .. }] if order_id == "ord-r21b"), "{:?}", a);
        // still Submitting (no ack yet) -> cancel_on_ack latched, nothing new posted
        let mut mgr3 = MakerManager::new(mk_cfg(), 100);
        mgr3.on_private_ws_connected();
        assert_eq!(mgr3.on_pair_book(&ok, now_utc, 1000.0, || "id-r21c".into()).len(), 1);
        assert!(mgr3.on_pair_book(&gone(0.0), now_utc, 1050.0, || "unused".into()).is_empty());
        assert!(mgr3.quotes["ns|btc-hr"].cancel_on_ack);
    }

    #[test]
    fn r21_depth_limit_is_break_even_hedge_px_and_multi_level_depth_keeps_quote() {
        let now_utc = 1_700_000_000 * SEC;
        let settle = now_utc + 1800 * SEC;
        let mut cfg = mk_cfg();
        cfg.min_kalshi_depth_mult = 1.25; // live config; effective floor 2.0
        let mut mgr = MakerManager::new(cfg, 100);
        mgr.on_private_ws_connected();
        assert!((mgr.depth_mult() - 2.0).abs() < 1e-12);
        // no quote yet: limit = break-even for the quote that would be posted now
        let tgt = target_pm_maker_px(0.55, 0.02).unwrap();
        let qpx = tgt.min(round(0.39 + 0.01, 2));
        let lim = mgr.kalshi_depth_limit_px("ns|btc-hr", true, false, 0.55, Some(0.39), None);
        assert!((lim - max_kalshi_px_for(qpx, 0.55)).abs() < 1e-12 && lim >= 0.55);
        let inp = sample_input("ns|btc-hr", 0.55, 50.0, Some(0.39), Some(0.45), settle);
        assert_eq!(mgr.on_pair_book(&inp, now_utc, 1000.0, || "id-d".into()).len(), 1);
        mgr.on_post_ack("id-d", Some("ord-d".into()), true, false, false, false, 1100.0);
        let q = mgr.quotes["ns|btc-hr"].clone();
        // resting quote: limit = break-even for the resting quote price
        assert!((mgr.kalshi_depth_limit_px("ns|btc-hr", true, false, 0.55, Some(0.30), None) - max_kalshi_px_for(q.pm_px, 0.55)).abs() < 1e-12);
        // other side of the pair -> top of book only
        assert_eq!(mgr.kalshi_depth_limit_px("ns|btc-hr", false, true, 0.55, Some(0.39), None), 0.55);
        // top tick alone is below the keep threshold, but cumulative depth to break-even is enough -> keep (no cancel)
        let keep = q.qty * 2.0 * 0.75;
        let deep = sample_input("ns|btc-hr", 0.55, keep + 0.5, Some(0.39), Some(0.45), settle);
        assert!(mgr.on_pair_book(&deep, now_utc, 1200.0, || "u".into()).is_empty());
        // true multi-level depth below threshold -> cancel immediately (0 ms, no debounce)
        let thin = sample_input("ns|btc-hr", 0.55, keep - 0.5, Some(0.39), Some(0.45), settle);
        let a = mgr.on_pair_book(&thin, now_utc, 1200.0, || "u".into());
        assert!(matches!(&a[..], [MakerAction::CancelOrder { reason, .. }] if *reason == "kalshi_depth_dropped"), "{:?}", a);
    }
}

#[cfg(test)]
mod r22_unwind_ladder_tests {
    use super::*;

    /// Mirrors the main.rs Maker unwind loop pricing: step price -> $1-cap clamp -> skip duplicates.
    fn ladder(bid: Option<f64>, yes: bool, entry: f64, rem: f64, spent: f64, cap: f64) -> Vec<f64> {
        let (mut sent, mut n) = ([0.0f64; 4], 0usize);
        let mut out = vec![];
        for slip in MakerManager::MAKER_UNWIND_LADDER {
            let (b, a) = if yes { (bid, None) } else { (None, bid.map(|x| 1.0 - x)) };
            let px = MakerManager::unwind_step_price(b, a, yes, entry, slip, 3);
            let Some(px) = MakerManager::unwind_ladder_step(px, entry, rem, spent, cap) else { break };
            if MakerManager::unwind_px_sent(&sent, n, px) { continue; }
            sent[n] = px; n += 1;
            out.push(px);
        }
        out
    }
    fn no_dups(v: &[f64]) -> bool { v.iter().enumerate().all(|(i, p)| v[..i].iter().all(|q| (q - p).abs() > 1e-9)) }

    #[test]
    fn r22_maker_ladder_steps_1_3_6_10_no_duplicates() {
        assert_eq!(MakerManager::MAKER_UNWIND_LADDER, [0.01, 0.03, 0.06, 0.10]);
        let v = ladder(Some(0.85), true, 0.86, 1.0, 0.0, 1.0);
        assert_eq!(v, vec![0.84, 0.82, 0.79, 0.75]);
        assert!(no_dups(&v));
        // NO side: NO sell bid 0.40 -> same ladder in NO-price space
        let v = ladder(Some(0.40), false, 0.41, 1.0, 0.0, 1.0);
        assert_eq!(v, vec![0.39, 0.37, 0.34, 0.30]);
    }

    #[test]
    fn r22_maker_ladder_respects_unwind_cap_floor_and_skips_clamped_duplicates() {
        // 5 contracts: each cent of slip costs ~$0.05 + fee, so the $1 cap binds inside the ladder.
        let (entry, rem, cap) = (0.86, 5.0, 1.0);
        let v = ladder(Some(0.85), true, entry, rem, 0.0, cap);
        assert!(v.len() >= 2, "{:?}", v);
        assert!(no_dups(&v), "{:?}", v);
        for p in &v { assert!(MakerManager::unwind_proposal(entry, *p, rem) <= cap + 1e-9, "px {} over cap", p); }
        assert!(v.iter().any(|p| *p > 0.75 + 1e-9 && *p < 0.79 + 1e-9) || v.last().unwrap() > &0.75, "deep steps must be clamped up: {:?}", v);
        // partially spent cap: prior unwind loss 0.90 leaves $0.10
        let v = ladder(Some(0.85), true, entry, rem, 0.90, cap);
        assert!(no_dups(&v), "{:?}", v);
        for p in &v { assert!(0.90 + MakerManager::unwind_proposal(entry, *p, rem) <= cap + 1e-9, "px {} over remaining cap", p); }
        // cap fully spent: only a price with zero estimated loss (sell at/above entry, fee 0) could fit
        let v = ladder(Some(0.85), true, entry, rem, 1.0, cap);
        for p in &v { assert!(MakerManager::unwind_proposal(entry, *p, rem) <= 1e-9, "{:?}", v); }
    }

    #[test]
    fn r22_maker_ladder_tick_floor_duplicates_skipped() {
        // bid 0.06: steps 0.05, 0.03, 0.01 (floor), 0.01 (floor, duplicate -> skipped)
        let v = ladder(Some(0.06), true, 0.07, 1.0, 0.0, 1.0);
        assert_eq!(v, vec![0.05, 0.03, 0.01]);
    }
}

#[cfg(test)]
mod r22_unwind_qty_order_tests {
    use super::*;

    /// Mirrors the HedgeFill Maker unwind loop in main.rs AFTER the r22 ordering fix:
    /// pm_unwind_qty is decided first; a sub-increment residual is residual_only (never unwind_failed);
    /// the $1-cap ladder check budgets the quantity actually sold (unwind_qty).
    /// Returns (sell_qty per ladder step, residual_only, unwind_failed).
    fn hedgefill_loop(rem0: f64, fill_qty: f64, bid: f64, entry: f64, spent: f64, cap: f64) -> (Vec<(f64, f64)>, bool, bool) {
        let (mut sent, mut n) = ([0.0f64; 4], 0usize);
        let rem = rem0;
        let (mut residual_only, mut unwind_failed) = (false, false);
        let mut sells = vec![];
        for slip in MakerManager::MAKER_UNWIND_LADDER {
            if rem <= 1e-6 { break; }
            let unwind_qty = MakerManager::pm_unwind_qty(rem, fill_qty);
            if unwind_qty <= 1e-6 {
                residual_only = true;
                break;
            }
            let px = MakerManager::unwind_step_price(Some(bid), None, true, entry, slip, 3);
            let Some(px) = MakerManager::unwind_ladder_step(px, entry, unwind_qty, spent, cap) else { break };
            if MakerManager::unwind_px_sent(&sent, n, px) { continue; }
            sent[n] = px; n += 1;
            sells.push((px, unwind_qty));
            // every step misses (0 filled) so rem is unchanged
        }
        if rem > 1e-6 && !residual_only { unwind_failed = true; }
        (sells, residual_only, unwind_failed)
    }

    #[test]
    fn r22_fractional_sub_increment_rem_near_cap_is_residual_only_not_unwind_failed() {
        let (rem, fill_qty, cap) = (0.41, 1.0, 1.0);
        assert_eq!(MakerManager::pm_unwind_qty(rem, fill_qty), 0.0);
        assert_eq!(MakerManager::pm_unwind_qty(0.99, 1.0), 0.0);
        // cap exhausted: the old order (ladder check with rem first) hits None and breaks before residual_only
        let spent = 1.01;
        assert_eq!(MakerManager::unwind_ladder_step(0.84, 0.86, rem, spent, cap), None);
        // fixed order: qty check first -> residual_only, no false unwind_failed, nothing sold
        let (sells, residual_only, unwind_failed) = hedgefill_loop(rem, fill_qty, 0.85, 0.86, spent, cap);
        assert!(sells.is_empty(), "{:?}", sells);
        assert!(residual_only);
        assert!(!unwind_failed);
        // also with the cap exactly spent
        let (sells, residual_only, unwind_failed) = hedgefill_loop(rem, fill_qty, 0.85, 0.86, 1.0, cap);
        assert!(sells.is_empty(), "{:?}", sells);
        assert!(residual_only && !unwind_failed);
    }

    #[test]
    fn r22_fractional_rem_1_41_budgets_cap_against_unwind_qty_1_0() {
        let (rem, fill_qty, entry, cap, spent) = (1.41, 2.0, 0.86, 1.0, 0.98);
        let unwind_qty = MakerManager::pm_unwind_qty(rem, fill_qty);
        assert_eq!(unwind_qty, 1.0);
        // budgeting rem=1.41 over-charges the cap and clamps the price higher than budgeting the 1.0 sold
        let with_rem = MakerManager::unwind_ladder_step(0.84, entry, rem, spent, cap).unwrap();
        let with_qty = MakerManager::unwind_ladder_step(0.84, entry, unwind_qty, spent, cap).unwrap();
        assert!(with_qty < with_rem - 1e-9, "qty {} vs rem {}", with_qty, with_rem);
        assert!(spent + MakerManager::unwind_proposal(entry, with_qty, unwind_qty) <= cap + 1e-9);
        // fixed loop sells unwind_qty = 1.0 at the price budgeted for 1.0
        let (sells, residual_only, _) = hedgefill_loop(rem, fill_qty, 0.85, entry, spent, cap);
        assert!(!residual_only);
        assert!(!sells.is_empty());
        for (px, q) in &sells {
            assert_eq!(*q, 1.0);
            assert!(spent + MakerManager::unwind_proposal(entry, *px, unwind_qty) <= cap + 1e-9, "px {}", px);
        }
        assert_eq!(sells[0].0, with_qty);
    }
}

#[cfg(test)]
mod r23_maker_limit_tests {
    use super::*;
    use crate::tm::SEC;

    fn cfg_with(max_open_orders: usize, max_open_usd: f64) -> MakerCfg {
        MakerCfg { enabled: true, dry_run: true, min_edge_pct: 0.02, max_order_usd: 2.0, max_open_orders,
            max_open_usd, min_kalshi_depth_mult: 3.0, cancel_before_expiry_s: 180.0, exclude_15m: true }
    }

    fn inp(mid: &str) -> PairQuoteInput {
        PairQuoteInput {
            match_id: mid.into(), pm_slug: format!("slug-{}", mid), kalshi_ticker: format!("KX-{}", mid),
            pm_yes: true, kalshi_yes: false, k_ask: 0.55, k_ask_size: 50.0, pm_bid: Some(0.35), pm_ask: Some(0.44),
            k_age_ms: 50.0, pm_age_ms: 50.0, settle_utc: 1_700_000_000 * SEC + 1800 * SEC,
        }
    }

    /// Post distinct markets until the manager refuses; return how many quotes were accepted.
    fn fill_quotes(m: &mut MakerManager) -> usize {
        let mut n = 0;
        for i in 0..40 {
            let key = format!("id-{}", i);
            let a = m.on_pair_book(&inp(&format!("m{}", i)), 1_700_000_000 * SEC, 1000.0 + i as f64, || key.clone());
            if a.iter().any(|x| matches!(x, MakerAction::PostOrder { .. })) {
                n += 1;
                // r24: only one quote may be Submitting at a time, so ack each post (as the live post worker does).
                m.on_post_ack(&key, Some(format!("oid-{}", i)), true, false, false, false, 1000.5 + i as f64);
            }
        }
        n
    }

    #[test]
    fn r23_hard_ceilings_are_15_orders_30_usd_and_2_usd_per_order() {
        assert_eq!(HARD_MAX_OPEN_ORDERS, 15);
        assert_eq!(HARD_MAX_OPEN_USD, 30.0);
        assert_eq!(HARD_MAX_ORDER_USD, 2.0);
    }

    #[test]
    fn r23_request_20_orders_50_usd_clamps_to_15_and_30() {
        let m = MakerManager::new(cfg_with(20, 50.0), 1000);
        assert_eq!(m.cfg.max_open_orders, 15);
        assert_eq!(m.cfg.max_open_usd, 30.0);
        assert_eq!(m.cfg.max_order_usd, 2.0);
        // At the ceiling: accepted unchanged.
        let m = MakerManager::new(cfg_with(15, 30.0), 1000);
        assert_eq!(m.cfg.max_open_orders, 15);
        assert_eq!(m.cfg.max_open_usd, 30.0);
        // Old r22 ceilings are no longer clamps.
        let m = MakerManager::new(cfg_with(6, 12.0), 1000);
        assert_eq!(m.cfg.max_open_orders, 6);
        assert_eq!(m.cfg.max_open_usd, 12.0);
    }

    #[test]
    fn r23_fifteen_open_orders_allowed_sixteenth_refused() {
        let mut m = MakerManager::new(cfg_with(15, 30.0), 1000);
        m.on_private_ws_connected();
        let n = fill_quotes(&mut m);
        println!("accepted {}", n);
        assert_eq!(n, 15);
        assert_eq!(m.quotes.len(), 15);
        assert!(m.open_usd() <= 30.0 + 1e-9);
    }

    #[test]
    fn r23_over_requested_orders_still_stop_at_15() {
        let mut m = MakerManager::new(cfg_with(20, 50.0), 1000);
        m.on_private_ws_connected();
        assert_eq!(fill_quotes(&mut m), 15);
    }

    #[test]
    fn r23_open_usd_cap_binds_exposure() {
        let mut m = MakerManager::new(cfg_with(15, 30.0), 1000);
        m.on_private_ws_connected();
        fill_quotes(&mut m);
        println!("open30 {}", m.open_usd());
        assert!(m.open_usd() <= 30.0 + 1e-9, "open {}", m.open_usd());
        // A tighter $10 open cap still limits exposure even though 15 orders are allowed.
        let mut m = MakerManager::new(cfg_with(15, 10.0), 1000);
        m.on_private_ws_connected();
        let n = fill_quotes(&mut m);
        println!("n10 {} open10 {}", n, m.open_usd());
        assert!(n < 15 && m.open_usd() <= 10.0 + 1e-9, "n {} open {}", n, m.open_usd());
    }
}

#[cfg(test)]
mod r24_maker_fill_rate_tests {
    use super::*;
    use crate::feeds::PmOrderEvt;
    use crate::tm::SEC;

    const NOW_UTC: Ts = 1_700_000_000 * SEC;

    fn cfg(min_edge_pct: f64) -> MakerCfg {
        MakerCfg { enabled: true, dry_run: true, min_edge_pct, max_order_usd: 2.0, max_open_orders: 8,
            max_open_usd: 16.0, min_kalshi_depth_mult: 3.0, cancel_before_expiry_s: 180.0, exclude_15m: true }
    }

    fn inp(k_ask: f64, pm_bid: f64, pm_ask: f64) -> PairQuoteInput {
        PairQuoteInput {
            match_id: "m1".into(), pm_slug: "slug-m1".into(), kalshi_ticker: "KX-m1".into(),
            pm_yes: true, kalshi_yes: false, k_ask, k_ask_size: 50.0, pm_bid: Some(pm_bid), pm_ask: Some(pm_ask),
            k_age_ms: 50.0, pm_age_ms: 50.0, settle_utc: NOW_UTC + 1800 * SEC,
        }
    }

    /// r23 pricing (whole-cent kalshi_max_fee), kept only to compare.
    fn r23_target(k_ask: f64, e: f64) -> Option<f64> {
        let raw = 1.0 / (1.0 + e) - k_ask - kalshi_max_fee(1.0, k_ask);
        let p = round(((raw * 100.0) + 1e-9).floor() / 100.0, 2);
        if (0.10..=0.90).contains(&p) { Some(p) } else { None }
    }

    fn cancel_evt(id: &str, qty: f64) -> PmOrderEvt {
        PmOrderEvt { order_side: None, order_intent: None, order_qty: Some(qty), id: id.into(), slug: "slug-m1".into(),
            state: "ORDER_STATE_CANCELED".into(), cum_qty: 0.0, leaves_qty: qty, avg_px: None, last_shares: 0.0,
            last_px: None, exec_type: "EXECUTION_TYPE_CANCELED".into(), is_snapshot: false, reject_reason: None }
    }

    /// Post at t0 and ack 10 ms later; returns the manager with one Resting quote at outcome px 0.36.
    fn resting(e: f64, t0: f64) -> (MakerManager, f64) { resting_k(e, t0, 0.55) }

    fn resting_k(e: f64, t0: f64, k: f64) -> (MakerManager, f64) {
        let mut m = MakerManager::new(cfg(e), 1000);
        m.on_private_ws_connected();
        let a = m.on_pair_book(&inp(k, 0.35, 0.44), NOW_UTC, t0, || "idem-1".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]), "{:?}", a);
        m.on_post_ack("idem-1", Some("ord-1".into()), true, false, false, false, t0 + 10.0);
        assert_eq!(m.quotes["m1"].state, QuoteState::Resting);
        assert_eq!(m.quotes["m1"].pm_px, 0.36);
        let qty = m.quotes["m1"].qty;
        (m, qty)
    }

    fn cancel_reasons(a: &[MakerAction]) -> Vec<&'static str> {
        a.iter().filter_map(|x| match x { MakerAction::CancelOrder { reason, .. } => Some(*reason), _ => None }).collect()
    }

    #[test]
    fn r24_target_px_true_fee_whole_cent_and_positive_edge_020_to_080() {
        for &e in &[0.025, 0.015] {
            let mut better = 0;
            for i in 20..=80 {
                let k = i as f64 / 100.0;
                let p = target_pm_maker_px(k, e).expect("priced");
                assert!((p * 100.0 - (p * 100.0).round()).abs() < 1e-9, "not whole cent {} at k {}", p, k);
                let edge = maker_pair_edge(p, k);
                assert!(edge >= e - 1e-9, "edge {} < {} at k {}", edge, e, k);
                // Highest such cent: one cent more fails min_edge.
                assert!(maker_pair_edge(round(p + 0.01, 2), k) < e - 1e-12, "not the highest cent at k {}", k);
                // Exact post-fee net per contract is positive, and stays so at any qty (fee is sub-additive).
                let net = 1.0 - (p + k + kalshi_fee(1.0, k));
                assert!(net > 0.0, "net {} at k {}", net, k);
                for q in 1..=6 {
                    let qf = q as f64;
                    assert!(qf * (1.0 - p - k) - kalshi_fee(qf, k) > 0.0, "qty {} k {}", q, k);
                }
                let old = r23_target(k, e).unwrap();
                assert!(p >= old && p - old <= 0.01 + 1e-9, "k {} r24 {} r23 {}", k, p, old);
                if p > old + 1e-9 { better += 1; }
                if i % 10 == 0 {
                    println!("min_edge {:.3} k_ask {:.2} r23 {:.2} r24 {:.2} discount {:.0}c net_edge {:.2}%",
                        e, k, old, p, ((1.0 - k) - p) * 100.0 + 1e-6, edge * 100.0);
                }
            }
            println!("min_edge {:.3}: r24 one cent higher than r23 at {} of 61 k_ask cents", e, better);
            assert!(better > 0);
        }
        // Spot checks against Gemini's table (1.5%) and the 2.5% live setting.
        assert_eq!(target_pm_maker_px(0.20, 0.015), Some(0.77));
        assert_eq!(target_pm_maker_px(0.30, 0.015), Some(0.67));
        assert_eq!(target_pm_maker_px(0.50, 0.015), Some(0.46));
        assert_eq!(target_pm_maker_px(0.70, 0.015), Some(0.27));
        assert_eq!(target_pm_maker_px(0.80, 0.015), Some(0.17));
        assert_eq!(target_pm_maker_px(0.20, 0.025), Some(0.76));
        assert_eq!(r23_target(0.20, 0.025), Some(0.75));
        assert_eq!(target_pm_maker_px(0.50, 0.025), Some(0.45));
    }

    #[test]
    fn r24_outbid_decision_pure() {
        let e = 0.025; // k 0.55 -> target 0.40
        assert_eq!(target_pm_maker_px(0.55, e), Some(0.40));
        let d = |q, rest, bid, ask, age, used| outbid_decision(q, rest, Some(bid), Some(ask), age, 0.55, e, used);
        // Not outbid (we are the best bid).
        assert_eq!(d(0.36, 10_000.0, 0.36, 0.44, 50.0, 0), OutbidDecision::Hold);
        // Outbid but inside the minimum rest window: hold steady.
        assert_eq!(d(0.36, 3_999.0, 0.37, 0.44, 50.0, 0), OutbidDecision::Hold);
        // Outbid on a stale PM book: hold.
        assert_eq!(d(0.36, 10_000.0, 0.37, 0.44, MAX_QUOTE_AGE_MS + 1.0, 0), OutbidDecision::Hold);
        // Outbid, rested, profitable: step to bid + 1c.
        assert_eq!(d(0.36, 4_000.0, 0.37, 0.44, 50.0, 0), OutbidDecision::Reprice { new_px: 0.38 });
        // Outbid at exactly the target: join it.
        assert_eq!(d(0.36, 5_000.0, 0.40, 0.44, 50.0, 0), OutbidDecision::Reprice { new_px: 0.40 });
        // One-tick spread: join the bid rather than cross.
        assert_eq!(d(0.36, 5_000.0, 0.38, 0.39, 50.0, 0), OutbidDecision::Reprice { new_px: 0.38 });
        // Outbid above our max profitable price: evict to free the slot.
        assert_eq!(d(0.36, 5_000.0, 0.41, 0.44, 50.0, 0), OutbidDecision::Evict);
        // Reprice budget spent: evict.
        assert_eq!(d(0.36, 5_000.0, 0.37, 0.44, 50.0, MAX_REPRICES_PER_WINDOW), OutbidDecision::Evict);
        // No PM bid: hold.
        assert_eq!(outbid_decision(0.36, 9_000.0, None, Some(0.44), 50.0, 0.55, e, 0), OutbidDecision::Hold);
    }

    #[test]
    fn r24_outbid_reprice_cycle_uses_short_cooldown_and_reposts_higher() {
        let (mut m, qty) = resting(0.025, 1000.0);
        // Outbid at 0.37 but only 2 s rested: anti-churn holds, nothing sent.
        assert!(m.on_pair_book(&inp(0.55, 0.37, 0.44), NOW_UTC, 3_010.0, || "x".into()).is_empty());
        assert_eq!(m.quotes["m1"].state, QuoteState::Resting);
        // Same book after the rest window: one reprice cancel.
        let a = m.on_pair_book(&inp(0.55, 0.37, 0.44), NOW_UTC, 5_010.0, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_reprice"]);
        assert_eq!(m.stats_outbid_reprice, 1);
        assert_eq!(m.quotes["m1"].state, QuoteState::Canceling);
        // Further ticks while Canceling send nothing (no thrash).
        assert!(m.on_pair_book(&inp(0.55, 0.37, 0.44), NOW_UTC, 5_100.0, || "x".into()).is_empty());
        // Cancel lands: short reprice cooldown, not the 25 s one.
        m.on_order_evt(&cancel_evt("ord-1", qty), 5_200.0);
        assert!(!m.quotes.contains_key("m1"));
        assert_eq!(m.cooldown_until_ms["m1"], 5_200.0 + REPRICE_COOLDOWN_MS);
        assert!(m.reprice_pending.is_empty());
        assert!(m.on_pair_book(&inp(0.55, 0.37, 0.44), NOW_UTC, 6_000.0, || "idem-2".into()).is_empty());
        let a = m.on_pair_book(&inp(0.55, 0.37, 0.44), NOW_UTC, 6_300.0, || "idem-2".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { pm_yes_px, .. }] if (*pm_yes_px - 0.38).abs() < 1e-9), "{:?}", a);
    }

    #[test]
    fn r24_outbid_unprofitable_evicts_and_frees_slot_with_full_cooldown() {
        let (mut m, qty) = resting(0.025, 1000.0);
        let a = m.on_pair_book(&inp(0.55, 0.41, 0.44), NOW_UTC, 6_000.0, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_evict"]);
        assert_eq!((m.stats_outbid_evict, m.stats_outbid_reprice), (1, 0));
        m.on_order_evt(&cancel_evt("ord-1", qty), 6_100.0);
        assert!(m.quotes.is_empty(), "slot freed");
        assert_eq!(m.cooldown_until_ms["m1"], 6_100.0 + COOLDOWN_CANCEL_MS);
    }

    #[test]
    fn r24_adverse_kalshi_cancel_still_wins_over_outbid() {
        let (mut m, _) = resting(0.025, 1000.0);
        // Kalshi moved to 0.62 (edge gone) while also outbid: keep the r23 adverse reason and 25 s cooldown path.
        let a = m.on_pair_book(&inp(0.62, 0.37, 0.44), NOW_UTC, 6_000.0, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["kalshi_moved_edge_gone"]);
        assert_eq!((m.stats_outbid_reprice, m.stats_outbid_evict), (0, 0));
        assert!(m.reprice_pending.is_empty());
    }

    #[test]
    fn r24_reprice_budget_per_minute_then_evict() {
        // k 0.45 -> target 0.50, so three one-cent-step reprices from 0.36 all stay profitable.
        let (mut m, qty) = resting_k(0.025, 1000.0, 0.45);
        assert_eq!(target_pm_maker_px(0.45, 0.025), Some(0.50));
        let mut t = 1000.0;
        let mut px = 0.36;
        for n in 0..MAX_REPRICES_PER_WINDOW {
            t += MIN_REST_BEFORE_REPRICE_MS + 10.0;
            let bid = round(px + 0.01, 2);
            let a = m.on_pair_book(&inp(0.45, bid, 0.48), NOW_UTC, t, || "x".into());
            assert_eq!(cancel_reasons(&a), vec!["pm_outbid_reprice"], "cycle {}", n);
            let oid = m.quotes["m1"].order_id.clone().unwrap();
            m.on_order_evt(&cancel_evt(&oid, qty), t + 10.0);
            t += REPRICE_COOLDOWN_MS + 20.0;
            let idem = format!("idem-r{}", n);
            let a = m.on_pair_book(&inp(0.45, bid, 0.48), NOW_UTC, t, || idem.clone());
            assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]), "{:?}", a);
            m.on_post_ack(&idem, Some(format!("ord-r{}", n)), true, false, false, false, t + 5.0);
            px = m.quotes["m1"].pm_px;
            assert_eq!(px, round(bid + 0.01, 2));
        }
        // Fourth outbid inside the same minute: evict instead of another reprice.
        t += MIN_REST_BEFORE_REPRICE_MS + 10.0;
        assert!(t - 1000.0 < REPRICE_WINDOW_MS);
        let bid = round(px + 0.01, 2);
        assert!(bid < 0.47);
        let a = m.on_pair_book(&inp(0.45, bid, 0.48), NOW_UTC, t, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_evict"]);
        assert_eq!((m.stats_outbid_reprice, m.stats_outbid_evict), (MAX_REPRICES_PER_WINDOW as u64, 1));
    }

    #[test]
    fn r24_global_reprice_gap_holds_second_market() {
        let mut m = MakerManager::new(cfg(0.025), 1000);
        m.on_private_ws_connected();
        let mk = |id: &str, bid: f64| { let mut x = inp(0.55, bid, 0.44); x.match_id = id.into(); x.pm_slug = format!("slug-{}", id); x };
        for (id, idem, oid) in [("a", "ia", "oa"), ("b", "ib", "ob")] {
            let a = m.on_pair_book(&mk(id, 0.35), NOW_UTC, 1000.0, || idem.into());
            assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]));
            m.on_post_ack(idem, Some(oid.into()), true, false, false, false, 1010.0);
        }
        // Both outbid at the same moment: only one reprice cancel goes out; the other holds (still Resting).
        let a1 = m.on_pair_book(&mk("a", 0.37), NOW_UTC, 6000.0, || "x".into());
        let a2 = m.on_pair_book(&mk("b", 0.37), NOW_UTC, 6000.5, || "x".into());
        assert_eq!(cancel_reasons(&a1), vec!["pm_outbid_reprice"]);
        assert!(a2.is_empty());
        assert_eq!(m.quotes["b"].state, QuoteState::Resting);
        // After the global gap the second market reprices.
        let a3 = m.on_pair_book(&mk("b", 0.37), NOW_UTC, 6000.0 + REPRICE_GLOBAL_GAP_MS, || "x".into());
        assert_eq!(cancel_reasons(&a3), vec!["pm_outbid_reprice"]);
        assert_eq!(m.stats_outbid_reprice, 2);
        // Evicts share the same global gap: a third market outbid above target right after holds.
        let a = m.on_pair_book(&mk("c", 0.35), NOW_UTC, 1000.0, || "ic".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]));
        m.on_post_ack("ic", Some("oc".into()), true, false, false, false, 1010.0);
        let t = 6000.0 + REPRICE_GLOBAL_GAP_MS;
        assert!(m.on_pair_book(&mk("c", 0.41), NOW_UTC, t + 10.0, || "x".into()).is_empty());
        let a = m.on_pair_book(&mk("c", 0.41), NOW_UTC, t + REPRICE_GLOBAL_GAP_MS, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_evict"]);
    }

    #[test]
    fn r24_one_tick_spread_outbid_reprices_and_reposts_at_join() {
        let (mut m, qty) = resting(0.025, 1000.0); // resting at 0.36, target 0.40
        let a = m.on_pair_book(&inp(0.55, 0.38, 0.39), NOW_UTC, 6_000.0, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_reprice"]);
        m.on_order_evt(&cancel_evt("ord-1", qty), 6_050.0);
        assert_eq!(m.cooldown_until_ms["m1"], 6_050.0 + REPRICE_COOLDOWN_MS);
        let a = m.on_pair_book(&inp(0.55, 0.38, 0.39), NOW_UTC, 6_050.0 + REPRICE_COOLDOWN_MS, || "idem-2".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { pm_yes_px, .. }] if (*pm_yes_px - 0.38).abs() < 1e-9), "{:?}", a);
        assert_eq!(m.quotes["m1"].pm_px, 0.38);
    }

    #[test]
    fn r24_one_tick_spread_initial_entry_joins_bid() {
        let mut m = MakerManager::new(cfg(0.025), 1000);
        m.on_private_ws_connected();
        assert!(target_pm_maker_px(0.55, 0.025).unwrap() >= 0.39);
        let a = m.on_pair_book(&inp(0.55, 0.38, 0.39), NOW_UTC, 1000.0, || "i".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { pm_yes_px, .. }] if (*pm_yes_px - 0.38).abs() < 1e-9), "{:?}", a);
        let q = &m.quotes["m1"];
        assert!(q.pm_px < 0.39 && q.pm_px <= target_pm_maker_px(0.55, 0.025).unwrap());
        assert!(maker_pair_edge(q.pm_px, 0.55) >= 0.025);
        assert_eq!(m.stats_skip_below_pm_bid, 0);
        // NO-side quote (posted on the YES book at 1 - px) joins the same way.
        let mut m2 = MakerManager::new(cfg(0.025), 1000);
        m2.on_private_ws_connected();
        let mut x = inp(0.55, 0.38, 0.39);
        x.pm_yes = false; x.kalshi_yes = true;
        let a = m2.on_pair_book(&x, NOW_UTC, 1000.0, || "j".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { pm_yes_px, .. }] if (*pm_yes_px - 0.62).abs() < 1e-9), "{:?}", a);
        // Target below the ask on a 1-tick book where target < pm_bid still skips (and counts).
        let mut m3 = MakerManager::new(cfg(0.025), 1000);
        m3.on_private_ws_connected();
        assert!(m3.on_pair_book(&inp(0.55, 0.42, 0.43), NOW_UTC, 1000.0, || "k".into()).is_empty());
        assert_eq!(m3.stats_skip_below_pm_bid, 1);
        // Depth limit prices the joined quote, not bid + 1c.
        let m4 = MakerManager::new(cfg(0.025), 1000);
        assert_eq!(m4.kalshi_depth_limit_px("m1", true, false, 0.55, Some(0.38), Some(0.39)), max_kalshi_px_for(0.38, 0.55));
        assert_eq!(m4.kalshi_depth_limit_px("m1", true, false, 0.55, Some(0.38), Some(0.44)), max_kalshi_px_for(0.39, 0.55));
        assert_eq!(entry_quote_px(0.40, 0.38, Some(0.39)), 0.38);
        assert_eq!(entry_quote_px(0.40, 0.38, Some(0.44)), 0.39);
        assert_eq!(entry_quote_px(0.40, 0.40, Some(0.44)), 0.40);
        assert_eq!(entry_quote_px(0.40, 0.38, None), 0.39);
    }

    #[test]
    fn r24_quiet_pm_book_outbid_reprices_with_connection_liveness() {
        use crate::pmbook::{PmBooks, PM_MAKER_STALE_AGE_MS};
        let (mut m, _) = resting(0.025, 1000.0);
        let mut b = PmBooks::default();
        b.conn_up(0, 0.0);
        let fr = br#"{"marketData":{"marketSlug":"slug-m1","bids":[{"px":{"value":"0.37"},"qty":"5"}],"offers":[{"px":{"value":"0.44"},"qty":"5"}]}}"#;
        let h = b.handle(fr, 2_000.0);
        b.note_frame(0, &h, 2_000.0);
        // Outbid at 2.0 s (inside the 4 s rest window), then the slug goes quiet; other slugs keep the conn live.
        let busy = br#"{"marketData":{"marketSlug":"other","bids":[{"px":{"value":"0.50"},"qty":"5"}],"offers":[{"px":{"value":"0.52"},"qty":"5"}]}}"#;
        let h = b.handle(busy, 9_900.0);
        b.note_frame(0, &h, 9_900.0);
        let mut x = inp(0.55, 0.37, 0.44);
        // r23 per-slug delta age (8 s) would hold forever:
        x.pm_age_ms = 10_000.0 - 2_000.0;
        assert!(m.on_pair_book(&x, NOW_UTC, 10_000.0, || "x".into()).is_empty());
        // r24 connection-level age: fresh -> reprice.
        x.pm_age_ms = b.maker_age_ms("slug-m1", 10_000.0, MAX_QUOTE_AGE_MS);
        assert_eq!(x.pm_age_ms, 0.0);
        let a = m.on_pair_book(&x, NOW_UTC, 10_000.0, || "x".into());
        assert_eq!(cancel_reasons(&a), vec!["pm_outbid_reprice"]);
        // Disconnected PM WS: the same quiet book is stale for Maker (no new posts on it).
        b.on_disconnect(0);
        assert_eq!(b.maker_age_ms("slug-m1", 10_001.0, MAX_QUOTE_AGE_MS), PM_MAKER_STALE_AGE_MS);
        let mut m2 = MakerManager::new(cfg(0.025), 1000);
        m2.on_private_ws_connected();
        let mut y = inp(0.55, 0.35, 0.44);
        y.pm_age_ms = b.maker_age_ms("slug-m1", 10_001.0, MAX_QUOTE_AGE_MS);
        assert!(m2.on_pair_book(&y, NOW_UTC, 10_001.0, || "y".into()).is_empty());
    }

    fn three_resting() -> MakerManager {
        let mut m = MakerManager::new(cfg(0.025), 1000);
        m.on_private_ws_connected();
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            let mut x = inp(0.55, 0.35, 0.44);
            x.match_id = id.to_string();
            x.pm_slug = format!("slug-{}", id);
            let idem = format!("i{}", id);
            let a = m.on_pair_book(&x, NOW_UTC, 1000.0 + i as f64, || idem.clone());
            assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]));
            m.on_post_ack(&idem, Some(format!("o{}", id)), true, false, false, false, 1000.5 + i as f64);
        }
        assert!(m.quotes.values().all(|q| q.state == QuoteState::Resting));
        m
    }

    #[test]
    fn r24_circuit_breaker_emits_cancel_all_first() {
        let mut m = three_resting();
        let a = m.trip_circuit_breaker(2000.0, "test".into());
        assert!(matches!(a.first(), Some(MakerAction::CancelAll { reason: "circuit_breaker" })), "{:?}", a);
        assert_eq!(a.iter().filter(|x| matches!(x, MakerAction::CancelAll { .. })).count(), 1);
        assert_eq!(cancel_reasons(&a), vec!["circuit_breaker"; 3]);
        assert!(m.quotes.values().all(|q| q.state == QuoteState::Canceling));
        assert!(m.trip_circuit_breaker(2001.0, "again".into()).is_empty());
    }

    #[test]
    fn r24_private_ws_disconnect_emits_cancel_all_first() {
        let mut m = three_resting();
        let a = m.on_private_ws_disconnected(2000.0);
        assert!(matches!(a.first(), Some(MakerAction::CancelAll { reason: "private_ws_disconnected" })), "{:?}", a);
        assert_eq!(cancel_reasons(&a), vec!["private_ws_disconnected"; 3]);
        assert!(m.quotes.values().all(|q| q.state == QuoteState::Canceling));
        // No quotes: no CancelAll (unchanged r23 behaviour).
        let mut e = MakerManager::new(cfg(0.025), 1000);
        e.on_private_ws_connected();
        assert!(e.on_private_ws_disconnected(2000.0).is_empty());
    }

    #[test]
    fn r24_only_one_quote_submitting_at_a_time() {
        let mut m = MakerManager::new(cfg(0.025), 1000);
        m.on_private_ws_connected();
        let mk = |id: &str| { let mut x = inp(0.55, 0.35, 0.44); x.match_id = id.into(); x.pm_slug = format!("slug-{}", id); x };
        assert!(matches!(m.on_pair_book(&mk("a"), NOW_UTC, 1000.0, || "ia".into()).as_slice(), [MakerAction::PostOrder { .. }]));
        assert_eq!(m.quotes["a"].state, QuoteState::Submitting);
        // A second market cannot post while "a" is still Submitting, even later in time.
        assert!(m.on_pair_book(&mk("b"), NOW_UTC, 1000.0, || "ib".into()).is_empty());
        assert!(m.on_pair_book(&mk("b"), NOW_UTC, 1800.0, || "ib".into()).is_empty());
        assert_eq!(m.quotes.len(), 1);
        // After the ack, "b" posts.
        m.on_post_ack("ia", Some("oa".into()), true, false, false, false, 1900.0);
        assert!(matches!(m.on_pair_book(&mk("b"), NOW_UTC, 1901.0, || "ib".into()).as_slice(), [MakerAction::PostOrder { .. }]));
        // A rejected / stale-dropped post also frees the in-flight slot.
        assert!(m.on_pair_book(&mk("c"), NOW_UTC, 1902.0, || "ic".into()).is_empty());
        m.on_post_ack("ib", None, false, true, false, true, 2500.0);
        assert!(!m.quotes.values().any(|q| q.state == QuoteState::Submitting));
        assert!(matches!(m.on_pair_book(&mk("c"), NOW_UTC, 2501.0, || "ic".into()).as_slice(), [MakerAction::PostOrder { .. }]));
    }

    #[test]
    fn r24_skip_maker_below_pm_bid_counter() {
        let mut m = MakerManager::new(cfg(0.025), 1000);
        m.on_private_ws_connected();
        assert_eq!(m.stats_skip_below_pm_bid, 0);
        // target 0.40 < PM bid 0.42: skip and count each tick.
        for (i, t) in [1000.0, 1100.0, 1200.0].iter().enumerate() {
            assert!(m.on_pair_book(&inp(0.55, 0.42, 0.44), NOW_UTC, *t, || "x".into()).is_empty());
            assert_eq!(m.stats_skip_below_pm_bid, i as u64 + 1);
        }
        // target == PM bid (0.40): joins, not counted.
        let a = m.on_pair_book(&inp(0.55, 0.40, 0.44), NOW_UTC, 1300.0, || "i".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]), "{:?}", a);
        assert_eq!(m.stats_skip_below_pm_bid, 3);
        // Other skip reasons (stale PM book) do not count.
        let mut m2 = MakerManager::new(cfg(0.025), 1000);
        m2.on_private_ws_connected();
        let mut stale = inp(0.55, 0.42, 0.44);
        stale.pm_age_ms = MAX_QUOTE_AGE_MS + 1.0;
        assert!(m2.on_pair_book(&stale, NOW_UTC, 1000.0, || "x".into()).is_empty());
        assert_eq!(m2.stats_skip_below_pm_bid, 0);
        // At 1.5% the same book is quotable (target 0.41 -> skip; 0.42 bid still above), counter tracks per config.
        let mut m3 = MakerManager::new(cfg(0.015), 1000);
        m3.on_private_ws_connected();
        assert_eq!(target_pm_maker_px(0.55, 0.015), Some(0.41));
        assert!(m3.on_pair_book(&inp(0.55, 0.42, 0.44), NOW_UTC, 1000.0, || "x".into()).is_empty());
        assert_eq!(m3.stats_skip_below_pm_bid, 1);
        let a = m3.on_pair_book(&inp(0.55, 0.41, 0.44), NOW_UTC, 1100.0, || "y".into());
        assert!(matches!(a.as_slice(), [MakerAction::PostOrder { .. }]));
        assert_eq!(m3.stats_skip_below_pm_bid, 1);
    }
}
