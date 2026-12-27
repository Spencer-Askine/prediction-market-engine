//! Completely independent passive Polymarket US maker + Kalshi taker hedge shadow engine.
//! Zero live order capability, zero network sockets, zero impact on production latency.
//!
//! Phase 1B corrections:
//! - Rejects future Kalshi snapshots (`t_snap > target_t`) and stale books (`target_t - t_snap > max_book_age_ms`).
//! - Consumes available Kalshi ask-book depth **once** per delay scenario (never double-counts across fills).
//! - Aggregates fractional fill residuals (`pending_hedge_qty`) across fills so 1.5 + 1.5 -> 3 whole contracts hedged.
//! - Uses actual PM US maker fee schedule (default Tier 1: `maker_fee_rate = 0.0`, `maker_rebate_rate = 0.0` — NO taker promo rebate assumed!).
//! - Enforces `leg_cap_usd` before accepting/placing a resting bid.
//! - Reports full inventory principal (`outstanding_inventory_usd`), `paired_payout_usd`, and `worst_case_exposure_usd`.
//! - Includes dynamic bid calculation (`dynamic_bid`) and JSONL replay ingestion (`--replay <path>`).

use pm_rust::fees;
use serde::{Deserialize, Serialize};

pub const HEDGE_DELAYS_MS: [u64; 4] = [25, 50, 100, 250];

#[derive(Clone, Debug)]
pub struct SimConfig {
    pub cancel_latency_ms: u64,
    pub target_edge: f64,
    pub leg_cap_usd: f64,
    pub queue_fraction: f64,
    pub max_book_age_ms: u64,
    /// PM US maker fee rate (Tier 1 default: 0.0).
    pub maker_fee_rate: f64,
    /// PM US maker rebate rate (Tier 1 default: 0.0 — never assume taker promo rebate).
    pub maker_rebate_rate: f64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            cancel_latency_ms: 85,
            target_edge: 0.015,
            leg_cap_usd: 2.0,
            queue_fraction: 1.0,
            max_book_age_ms: 1000,
            maker_fee_rate: 0.0,
            maker_rebate_rate: 0.0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum MarketEvent {
    /// Displayed quote touch at `px` (does NOT guarantee execution!).
    QuoteTouch { t_ms: u64, pm_best_ask: f64, pm_best_bid: f64, pm_bid_size: f64 },
    /// Actual executed trade print hitting bids at `px` for `qty` contracts.
    TradePrint { t_ms: u64, px: f64, qty: f64 },
    /// Kalshi opposite-side ask book snapshot `[(px, qty), ...]` sorted best-to-worst.
    KalshiBook { t_ms: u64, asks: Vec<(f64, f64)> },
    /// Strategy requests canceling the resting PM bid (effective at `t_ms + cancel_latency_ms`).
    CancelReq { t_ms: u64 },
}

#[derive(Clone, Debug, Default)]
pub struct RestingOrder {
    pub bid_px: f64,
    pub qty: f64,
    pub ahead_qty: f64,
    pub cancel_ack_ms: Option<u64>,
    pub filled_qty: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct DelayBucketReport {
    pub hedge_delay_ms: u64,
    pub fills: u64,
    pub quote_touches: u64,
    pub cancel_race_fills: u64,
    pub partial_fills: u64,
    pub cap_rejected: bool,
    pub total_pm_filled_qty: f64,
    pub total_hedged_qty: f64,
    pub unhedged_qty: f64,
    pub adverse_events: u64,
    pub paired_payout_usd: f64,
    pub outstanding_inventory_usd: f64,
    pub worst_case_exposure_usd: f64,
    pub gross_pnl_usd: f64,
    pub net_pnl_usd: f64,
}

#[derive(Clone, Debug)]
struct FillRecord {
    t_fill_ms: u64,
    pm_px: f64,
    qty: f64,
    was_cancel_race: bool,
    was_partial: bool,
    k_ask_at_fill: Option<f64>,
}

/// Dynamic PM US bid price derived from live Kalshi opposite ask, target edge, and Kalshi taker fee.
pub fn dynamic_bid(k_ask: f64, target_edge: f64) -> Option<f64> {
    let k_fee = fees::KALSHI_THETA * k_ask * (1.0 - k_ask);
    let max_total = 1.0 / (1.0 + target_edge);
    let bid = ((max_total - k_ask - k_fee) * 100.0).floor() / 100.0;
    if bid >= 0.01 && bid <= 0.99 { Some(bid) } else { None }
}

fn fill_kalshi_mutable(asks: &mut [(f64, f64)], want_whole_qty: f64, already_reserved_k: f64, leg_cap_usd: f64) -> (f64, f64, f64, f64) {
    let mut rem = want_whole_qty;
    let mut filled = 0.0;
    let mut notional = 0.0;
    let mut fee_total = 0.0;
    let mut fee_reserved = 0.0;
    let rem_cap = (leg_cap_usd - already_reserved_k).max(0.0);
    for level in asks.iter_mut() {
        if rem < 1.0 - 1e-9 { break; }
        let mut take = rem.min(level.1).floor();
        while take >= 1.0 {
            let add_notional = take * level.0;
            let add_fee_cap = fees::kalshi_max_fee(take, level.0);
            if notional + add_notional <= rem_cap + 1e-9
                && notional + fee_reserved + add_notional + add_fee_cap <= rem_cap + 1e-9
            {
                break;
            }
            take -= 1.0;
        }
        if take >= 1.0 {
            level.1 -= take;
            filled += take;
            notional += take * level.0;
            fee_total += fees::kalshi_fee(take, level.0);
            fee_reserved += fees::kalshi_max_fee(take, level.0);
            rem -= take;
        }
    }
    (filled, notional, fee_total, fee_reserved)
}

pub fn simulate(
    events: &[MarketEvent],
    cfg: &SimConfig,
    initial_bid: f64,
    initial_qty: f64,
    initial_ahead_qty: f64,
) -> Vec<DelayBucketReport> {
    // Enforce configured leg cap BEFORE accepting/resting the quote.
    let maker_fee_est = initial_qty * initial_bid * cfg.maker_fee_rate;
    let cap_ok = initial_qty > 0.0
        && initial_bid > 0.0
        && initial_bid < 1.0
        && (initial_qty * initial_bid + maker_fee_est) <= cfg.leg_cap_usd + 1e-9;

    if !cap_ok {
        return HEDGE_DELAYS_MS
            .iter()
            .map(|&delay| DelayBucketReport {
                hedge_delay_ms: delay,
                fills: 0,
                quote_touches: 0,
                cancel_race_fills: 0,
                partial_fills: 0,
                cap_rejected: true,
                total_pm_filled_qty: 0.0,
                total_hedged_qty: 0.0,
                unhedged_qty: 0.0,
                adverse_events: 0,
                paired_payout_usd: 0.0,
                outstanding_inventory_usd: 0.0,
                worst_case_exposure_usd: 0.0,
                gross_pnl_usd: 0.0,
                net_pnl_usd: 0.0,
            })
            .collect();
    }

    let mut ord = RestingOrder {
        bid_px: initial_bid,
        qty: initial_qty,
        ahead_qty: initial_ahead_qty * cfg.queue_fraction,
        cancel_ack_ms: None,
        filled_qty: 0.0,
    };
    let mut quote_touches: u64 = 0;
    let mut k_snapshots: Vec<(u64, Vec<(f64, f64)>)> = Vec::new();
    let mut fills: Vec<FillRecord> = Vec::new();
    let mut latest_k_ask: Option<f64> = None;

    for ev in events {
        match ev {
            MarketEvent::KalshiBook { t_ms, asks } => {
                latest_k_ask = asks.first().map(|&(p, _)| p);
                k_snapshots.push((*t_ms, asks.clone()));
            }
            MarketEvent::QuoteTouch { t_ms, pm_best_ask, .. } => {
                if let Some(ack) = ord.cancel_ack_ms {
                    if *t_ms >= ack { continue; }
                }
                if *pm_best_ask <= ord.bid_px + 1e-9 && ord.qty - ord.filled_qty > 1e-9 {
                    quote_touches += 1;
                }
            }
            MarketEvent::CancelReq { t_ms } => {
                if ord.cancel_ack_ms.is_none() {
                    ord.cancel_ack_ms = Some(*t_ms + cfg.cancel_latency_ms);
                }
            }
            MarketEvent::TradePrint { t_ms, px, qty } => {
                let rem_ord = ord.qty - ord.filled_qty;
                if rem_ord <= 1e-9 { continue; }
                let was_cancel_race = match ord.cancel_ack_ms {
                    Some(ack) if *t_ms >= ack => continue,
                    Some(_) => true,
                    None => false,
                };
                if *px > ord.bid_px + 1e-9 { continue; }
                let mut left = *qty;
                if (*px - ord.bid_px).abs() <= 1e-9 && ord.ahead_qty > 0.0 {
                    let eaten = left.min(ord.ahead_qty);
                    ord.ahead_qty -= eaten;
                    left -= eaten;
                }
                if left > 1e-9 {
                    let take = left.min(rem_ord);
                    ord.filled_qty += take;
                    let was_partial = take + 1e-9 < rem_ord;
                    fills.push(FillRecord {
                        t_fill_ms: *t_ms,
                        pm_px: ord.bid_px,
                        qty: take,
                        was_cancel_race,
                        was_partial,
                        k_ask_at_fill: latest_k_ask,
                    });
                }
            }
        }
    }

    HEDGE_DELAYS_MS
        .iter()
        .map(|&delay| {
            // Clone snapshots for this delay scenario so depth is consumed ONCE per snapshot across all fills.
            let mut scenario_books = k_snapshots.clone();
            let mut rep = DelayBucketReport {
                hedge_delay_ms: delay,
                fills: fills.len() as u64,
                quote_touches,
                cancel_race_fills: 0,
                partial_fills: 0,
                cap_rejected: false,
                total_pm_filled_qty: 0.0,
                total_hedged_qty: 0.0,
                unhedged_qty: 0.0,
                adverse_events: 0,
                paired_payout_usd: 0.0,
                outstanding_inventory_usd: 0.0,
                worst_case_exposure_usd: 0.0,
                gross_pnl_usd: 0.0,
                net_pnl_usd: 0.0,
            };
            let mut pending_hedge_qty = 0.0;
            let mut total_k_cost = 0.0;
            let mut reserved_k_cost = 0.0;
            let mut total_pm_cost_gross = 0.0;
            let mut total_pm_cost_net = 0.0;

            for f in &fills {
                if f.was_cancel_race { rep.cancel_race_fills += 1; }
                if f.was_partial { rep.partial_fills += 1; }
                rep.total_pm_filled_qty += f.qty;
                let pm_gross_fee = f.qty * f.pm_px * cfg.maker_fee_rate;
                let pm_net_fee = pm_gross_fee * (1.0 - cfg.maker_rebate_rate);
                total_pm_cost_gross += f.qty * f.pm_px + pm_gross_fee;
                total_pm_cost_net += f.qty * f.pm_px + pm_net_fee;
                pending_hedge_qty += f.qty;

                let target_t = f.t_fill_ms + delay;
                // Strictly past-or-present snapshot within max_book_age_ms (NEVER future data leakage!).
                let snap_idx = scenario_books
                    .iter()
                    .rposition(|(t, _)| *t <= target_t && target_t - *t <= cfg.max_book_age_ms);

                if let Some(idx) = snap_idx {
                    if let (Some(k_then), Some(&(best_delayed, _))) = (f.k_ask_at_fill, scenario_books[idx].1.first()) {
                        if best_delayed > k_then + 1e-9 {
                            rep.adverse_events += 1;
                        }
                    }
                    let want_whole = pending_hedge_qty.floor();
                    if want_whole >= 1.0 {
                        let (h_qty, k_notional, k_fee, k_fee_rsv) = fill_kalshi_mutable(&mut scenario_books[idx].1, want_whole, reserved_k_cost, cfg.leg_cap_usd);
                        if h_qty > 0.0 {
                            rep.total_hedged_qty += h_qty;
                            pending_hedge_qty = (pending_hedge_qty - h_qty).max(0.0);
                            total_k_cost += k_notional + k_fee;
                            reserved_k_cost += k_notional + k_fee_rsv;
                        }
                    }
                }
            }

            rep.unhedged_qty = pending_hedge_qty;
            rep.paired_payout_usd = rep.total_hedged_qty * 1.0;
            rep.outstanding_inventory_usd = rep.unhedged_qty * initial_bid;
            rep.worst_case_exposure_usd = total_pm_cost_gross + total_k_cost - rep.paired_payout_usd;

            // Paired profitability across hedged quantity only (with proportional PM cost), while
            // outstanding_inventory_usd tracks unhedged PM principal separately.
            if rep.total_pm_filled_qty > 0.0 && rep.total_hedged_qty > 0.0 {
                let frac = rep.total_hedged_qty / rep.total_pm_filled_qty;
                rep.gross_pnl_usd = rep.paired_payout_usd - (total_pm_cost_gross * frac + total_k_cost);
                rep.net_pnl_usd = rep.paired_payout_usd - (total_pm_cost_net * frac + total_k_cost);
            }
            rep
        })
        .collect()
}

fn load_jsonl_events(path: &str) -> Result<Vec<MarketEvent>, String> {
    let txt = std::fs::read_to_string(path).map_err(|e| format!("read {}: {}", path, e))?;
    let mut out = Vec::new();
    for (i, line) in txt.lines().enumerate() {
        let s = line.trim();
        if s.is_empty() { continue; }
        let ev: MarketEvent = serde_json::from_str(s).map_err(|e| format!("line {}: {}", i + 1, e))?;
        out.push(ev);
    }
    Ok(out)
}

/// Continuous dynamic receive-order replay:
/// - Maintains PM displayed queue state (`pm_bid_px`, `pm_bid_size`) BEFORE and AFTER quoting.
/// - Starts with NO resting quote; only places/re-enters when a fresh `KalshiBook` has executable depth within `leg_cap_usd`.
/// - Withdraws (honoring `cancel_latency_ms`) whenever Kalshi depth disappears or becomes stale (`max_book_age_ms`).
/// - Tracks cumulative rounded Kalshi reserves separately from modeled cash PnL.
pub fn simulate_replay(events: &[MarketEvent], cfg: &SimConfig) -> Vec<DelayBucketReport> {
    let mut pm_bid_px: Option<f64> = None;
    let mut pm_bid_size: f64 = 0.0;
    let mut active: Option<RestingOrder> = None;
    let mut last_k_book_t: Option<u64> = None;
    let mut latest_k_ask: Option<f64> = None;
    let mut k_snapshots: Vec<(u64, Vec<(f64, f64)>)> = Vec::new();
    let mut fills: Vec<FillRecord> = Vec::new();
    let mut quote_touches: u64 = 0;

    let expire_if_stale = |t_ms: u64, last_k_t: Option<u64>, ord: &mut Option<RestingOrder>| {
        if let (Some(kt), Some(o)) = (last_k_t, ord.as_mut()) {
            let stale_at = kt.saturating_add(cfg.max_book_age_ms);
            if t_ms > stale_at {
                let ack = stale_at.saturating_add(cfg.cancel_latency_ms);
                o.cancel_ack_ms = Some(o.cancel_ack_ms.map_or(ack, |a| a.min(ack)));
            }
        }
    };

    for ev in events {
        let ev_t = match ev {
            MarketEvent::QuoteTouch { t_ms, .. }
            | MarketEvent::TradePrint { t_ms, .. }
            | MarketEvent::KalshiBook { t_ms, .. }
            | MarketEvent::CancelReq { t_ms } => *t_ms,
        };
        expire_if_stale(ev_t, last_k_book_t, &mut active);
        if let Some(o) = active.as_ref() {
            if o.cancel_ack_ms.map_or(false, |ack| ev_t >= ack) || o.qty - o.filled_qty <= 1e-9 {
                active = None;
            }
        }

        match ev {
            MarketEvent::QuoteTouch { pm_best_ask, pm_best_bid, pm_bid_size: sz, .. } => {
                pm_bid_px = Some(*pm_best_bid);
                pm_bid_size = *sz;
                if let Some(o) = active.as_ref() {
                    if *pm_best_ask <= o.bid_px + 1e-9 && o.qty - o.filled_qty > 1e-9 {
                        quote_touches += 1;
                    }
                }
            }
            MarketEvent::CancelReq { t_ms } => {
                if let Some(o) = active.as_mut() {
                    if o.cancel_ack_ms.is_none() {
                        o.cancel_ack_ms = Some(t_ms.saturating_add(cfg.cancel_latency_ms));
                    }
                }
            }
            MarketEvent::KalshiBook { t_ms, asks } => {
                last_k_book_t = Some(*t_ms);
                latest_k_ask = asks.first().map(|&(p, _)| p);
                k_snapshots.push((*t_ms, asks.clone()));

                let desired = asks.first().and_then(|&(k_ask, k_qty)| {
                    let bid = dynamic_bid(k_ask, cfg.target_edge)?;
                    let max_pm_qty = (cfg.leg_cap_usd / (bid * (1.0 + cfg.maker_fee_rate))).floor();
                    let max_k_qty = (cfg.leg_cap_usd / (k_ask + fees::kalshi_max_fee(1.0, k_ask))).floor();
                    let qty = k_qty.floor().min(max_pm_qty).min(max_k_qty);
                    if qty >= 1.0 { Some((bid, qty)) } else { None }
                });

                match desired {
                    None => {
                        if let Some(o) = active.as_mut() {
                            let ack = t_ms.saturating_add(cfg.cancel_latency_ms);
                            o.cancel_ack_ms = Some(o.cancel_ack_ms.map_or(ack, |a| a.min(ack)));
                        }
                    }
                    Some((bid, qty)) => {
                        let keep_existing = active
                            .as_ref()
                            .map_or(false, |o| o.cancel_ack_ms.is_none() && (o.bid_px - bid).abs() <= 1e-9 && (o.qty - qty).abs() <= 1e-9);
                        if !keep_existing {
                            let ahead = if pm_bid_px.map_or(false, |bp| (bp - bid).abs() <= 1e-9) {
                                pm_bid_size * cfg.queue_fraction
                            } else {
                                0.0
                            };
                            active = Some(RestingOrder {
                                bid_px: bid,
                                qty,
                                ahead_qty: ahead,
                                cancel_ack_ms: None,
                                filled_qty: 0.0,
                            });
                        }
                    }
                }
            }
            MarketEvent::TradePrint { t_ms, px, qty } => {
                if let Some(o) = active.as_mut() {
                    let rem_ord = o.qty - o.filled_qty;
                    if rem_ord <= 1e-9 { continue; }
                    let was_cancel_race = match o.cancel_ack_ms {
                        Some(ack) if *t_ms >= ack => continue,
                        Some(_) => true,
                        None => false,
                    };
                    if *px > o.bid_px + 1e-9 { continue; }
                    let mut left = *qty;
                    if (*px - o.bid_px).abs() <= 1e-9 && o.ahead_qty > 0.0 {
                        let eaten = left.min(o.ahead_qty);
                        o.ahead_qty -= eaten;
                        left -= eaten;
                    }
                    if left > 1e-9 {
                        let take = left.min(rem_ord);
                        o.filled_qty += take;
                        let was_partial = take + 1e-9 < rem_ord;
                        fills.push(FillRecord {
                            t_fill_ms: *t_ms,
                            pm_px: o.bid_px,
                            qty: take,
                            was_cancel_race,
                            was_partial,
                            k_ask_at_fill: latest_k_ask,
                        });
                    }
                }
            }
        }
    }

    HEDGE_DELAYS_MS
        .iter()
        .map(|&delay| {
            let mut scenario_books = k_snapshots.clone();
            let mut rep = DelayBucketReport {
                hedge_delay_ms: delay,
                fills: fills.len() as u64,
                quote_touches,
                cancel_race_fills: 0,
                partial_fills: 0,
                cap_rejected: false,
                total_pm_filled_qty: 0.0,
                total_hedged_qty: 0.0,
                unhedged_qty: 0.0,
                adverse_events: 0,
                paired_payout_usd: 0.0,
                outstanding_inventory_usd: 0.0,
                worst_case_exposure_usd: 0.0,
                gross_pnl_usd: 0.0,
                net_pnl_usd: 0.0,
            };
            let mut pending_hedge_qty = 0.0;
            let mut total_k_cost = 0.0;
            let mut reserved_k_cost = 0.0;
            let mut total_pm_cost_gross = 0.0;
            let mut total_pm_cost_net = 0.0;

            for f in &fills {
                if f.was_cancel_race { rep.cancel_race_fills += 1; }
                if f.was_partial { rep.partial_fills += 1; }
                rep.total_pm_filled_qty += f.qty;
                let pm_gross_fee = f.qty * f.pm_px * cfg.maker_fee_rate;
                let pm_net_fee = pm_gross_fee * (1.0 - cfg.maker_rebate_rate);
                total_pm_cost_gross += f.qty * f.pm_px + pm_gross_fee;
                total_pm_cost_net += f.qty * f.pm_px + pm_net_fee;
                pending_hedge_qty += f.qty;

                let target_t = f.t_fill_ms + delay;
                let snap_idx = scenario_books
                    .iter()
                    .rposition(|(t, _)| *t <= target_t && target_t - *t <= cfg.max_book_age_ms);

                if let Some(idx) = snap_idx {
                    if let (Some(k_then), Some(&(best_delayed, _))) = (f.k_ask_at_fill, scenario_books[idx].1.first()) {
                        if best_delayed > k_then + 1e-9 {
                            rep.adverse_events += 1;
                        }
                    }
                    let want_whole = pending_hedge_qty.floor();
                    if want_whole >= 1.0 {
                        let (h_qty, k_notional, k_fee, k_fee_rsv) = fill_kalshi_mutable(&mut scenario_books[idx].1, want_whole, reserved_k_cost, cfg.leg_cap_usd);
                        if h_qty > 0.0 {
                            rep.total_hedged_qty += h_qty;
                            pending_hedge_qty = (pending_hedge_qty - h_qty).max(0.0);
                            total_k_cost += k_notional + k_fee;
                            reserved_k_cost += k_notional + k_fee_rsv;
                        }
                    }
                }
            }

            rep.unhedged_qty = pending_hedge_qty;
            rep.paired_payout_usd = rep.total_hedged_qty * 1.0;
            let avg_pm_px = if rep.total_pm_filled_qty > 0.0 {
                fills.iter().map(|f| f.qty * f.pm_px).sum::<f64>() / rep.total_pm_filled_qty
            } else { 0.0 };
            rep.outstanding_inventory_usd = rep.unhedged_qty * avg_pm_px;
            rep.worst_case_exposure_usd = total_pm_cost_gross + total_k_cost - rep.paired_payout_usd;

            if rep.total_pm_filled_qty > 0.0 && rep.total_hedged_qty > 0.0 {
                let frac = rep.total_hedged_qty / rep.total_pm_filled_qty;
                rep.gross_pnl_usd = rep.paired_payout_usd - (total_pm_cost_gross * frac + total_k_cost);
                rep.net_pnl_usd = rep.paired_payout_usd - (total_pm_cost_net * frac + total_k_cost);
            }
            rep
        })
        .collect()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cfg = SimConfig::default();
    let events = if args.len() >= 3 && args[1] == "--replay" {
        match load_jsonl_events(&args[2]) {
            Ok(evs) => evs,
            Err(e) => { eprintln!("replay error: {}", e); std::process::exit(1); }
        }
    } else {
        vec![
            MarketEvent::KalshiBook { t_ms: 0, asks: vec![(0.45, 2.0), (0.47, 5.0)] },
            MarketEvent::QuoteTouch { t_ms: 10, pm_best_ask: 0.51, pm_best_bid: 0.51, pm_bid_size: 4.0 },
            MarketEvent::TradePrint { t_ms: 20, px: 0.51, qty: 2.0 },
            MarketEvent::TradePrint { t_ms: 35, px: 0.51, qty: 1.5 },
            MarketEvent::CancelReq { t_ms: 40 },
            MarketEvent::KalshiBook { t_ms: 60, asks: vec![(0.46, 2.0), (0.48, 5.0)] },
            MarketEvent::TradePrint { t_ms: 70, px: 0.51, qty: 1.5 },
            MarketEvent::KalshiBook { t_ms: 120, asks: vec![(0.48, 1.0), (0.50, 5.0)] },
            MarketEvent::KalshiBook { t_ms: 280, asks: vec![(0.51, 3.0)] },
        ]
    };
    let reports = simulate_replay(&events, &cfg);
    println!("{}", serde_json::to_string_pretty(&reports).unwrap());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_touch_does_not_fill_resting_bid() {
        let evs = vec![
            MarketEvent::KalshiBook { t_ms: 0, asks: vec![(0.45, 10.0)] },
            MarketEvent::QuoteTouch { t_ms: 10, pm_best_ask: 0.50, pm_best_bid: 0.50, pm_bid_size: 5.0 },
        ];
        let reps = simulate(&evs, &SimConfig::default(), 0.50, 2.0, 0.0);
        assert_eq!(reps[0].quote_touches, 1);
        assert_eq!(reps[0].fills, 0);
    }

    #[test]
    fn queue_position_and_cancel_race_and_adverse_selection() {
        let evs = vec![
            MarketEvent::KalshiBook { t_ms: 0, asks: vec![(0.45, 1.0), (0.47, 5.0)] },
            MarketEvent::TradePrint { t_ms: 10, px: 0.50, qty: 3.0 },
            MarketEvent::TradePrint { t_ms: 20, px: 0.50, qty: 1.0 },
            MarketEvent::CancelReq { t_ms: 30 },
            MarketEvent::KalshiBook { t_ms: 55, asks: vec![(0.48, 2.0)] },
            MarketEvent::TradePrint { t_ms: 60, px: 0.50, qty: 2.0 },
            MarketEvent::KalshiBook { t_ms: 200, asks: vec![(0.52, 2.0)] },
        ];
        let cfg = SimConfig { cancel_latency_ms: 85, ..Default::default() };
        let reps = simulate(&evs, &cfg, 0.50, 3.0, 3.0);
        assert_eq!(reps.len(), 4);
        assert_eq!(reps[0].fills, 2);
        assert_eq!(reps[0].cancel_race_fills, 1);
        assert_eq!(reps[0].partial_fills, 1);
        assert!(reps[3].adverse_events > 0);
        assert!(reps[3].gross_pnl_usd < reps[0].gross_pnl_usd);
    }
}
