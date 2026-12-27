//! Live order clients, ported from orders/kalshi_live.py and orders/pm_client.py (pt129), plus the venue executor
//! that the engine calls (executor.VenueExecutor). Every order rule is the Python rule; the few places where this
//! port is deliberately STRICTER are listed in DESIGN.md ("Live order client") and marked "stricter:" in the code.
//!
//! Gates before any order byte leaves the process (all must pass):
//!   * compile gate: the binary is built with the cargo feature "live" (the TLS order path does not exist otherwise),
//!   * CLI gate: pmr is started with --live,
//!   * the Python gates: mode live, config live_enabled true, arm file with the arm phrase, keys loaded, state_dir,
//!     no kill file, not auth-halted, date guard, (PM) not in Thursday maintenance, no unresolved journal entries.
pub mod clock;
pub mod common;
pub mod http;
pub mod kalshi;
pub mod liveexec;
pub mod pm;
pub mod pm_priv_obs;
pub mod pstate;
#[cfg(any(test, feature = "mock"))]
pub mod mock;
pub mod prewarm;
pub mod maker_worker;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod mock_tests;
#[cfg(test)]
mod engine_live_tests;
#[cfg(test)]
mod engine_concurrent_tests;
#[cfg(test)]
mod mock_concurrent_tests;
#[cfg(test)] mod notify_tests;
