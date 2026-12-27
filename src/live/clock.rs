//! Wall clock, monotonic clock and sleep behind one trait so every timing rule (1/s slot, lookups, settle polls,
//! kill-file grace, unhedged age) is testable with a fake clock.
use std::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

pub trait Clock {
    fn wall(&self) -> f64;
    fn mono(&self) -> f64;
    fn sleep(&self, s: f64);
}

pub struct SysClock { t0: Instant }
impl SysClock { pub fn new() -> SysClock { SysClock { t0: Instant::now() } } }
impl Default for SysClock { fn default() -> Self { Self::new() } }
impl Clock for SysClock {
    fn wall(&self) -> f64 { crate::tm::now_utc() as f64 / 1e6 }
    fn mono(&self) -> f64 { 1000.0 + self.t0.elapsed().as_secs_f64() }
    fn sleep(&self, s: f64) { if s > 0.0 { std::thread::sleep(Duration::from_secs_f64(s)) } }
}

/// Test clock: sleep() advances both clocks instantly and is recorded.
pub struct FakeClock { pub w: Cell<f64>, pub m: Cell<f64>, pub slept: RefCell<Vec<f64>> }
impl FakeClock {
    pub fn new(wall: f64) -> FakeClock { FakeClock { w: Cell::new(wall), m: Cell::new(5000.0), slept: RefCell::new(vec![]) } }
    pub fn advance(&self, s: f64) { self.w.set(self.w.get() + s); self.m.set(self.m.get() + s); }
    pub fn total_slept(&self) -> f64 { self.slept.borrow().iter().sum() }
}
impl Clock for FakeClock {
    /// microsecond resolution, like datetime.now() in the Python clients
    fn wall(&self) -> f64 { (self.w.get() * 1e6).round() / 1e6 }
    fn mono(&self) -> f64 { self.m.get() }
    fn sleep(&self, s: f64) { if s > 0.0 { self.slept.borrow_mut().push(s); self.advance(s); } }
}

/// US Eastern calendar date (YYYY-MM-DD) for a wall time.
pub fn et_date(wall: f64) -> String { crate::tm::date_str(crate::tm::utc_to_et(crate::tm::from_secs_f(wall))) }
/// (weekday Mon=0, minute of day) in US Eastern time.
pub fn et_weekday_minute(wall: f64) -> (i64, i64) {
    let t = crate::tm::utc_to_et(crate::tm::from_secs_f(wall));
    let day = crate::tm::day(t);
    let wd = (day + 3).rem_euclid(7); // 1970-01-01 was a Thursday (3)
    let p = crate::tm::parts(t);
    (wd, p.3 * 60 + p.4)
}
