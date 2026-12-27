//! The client's persisted JSON state (pm_client._State): daily counters, last order wall time (the 1/s slot survives
//! restarts), unhedged exposure, open orders and the pending journal (written BEFORE a request is sent).
//! Same field names as the Python state file. Unreadable existing file -> StateError (refuse to trade).
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Unh { pub usd: f64, pub since: f64 }

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(default)]
pub struct StateD {
    pub day: Option<String>,
    pub orders_today: u32,
    pub losses_today: f64,
    pub last_order_wall: f64,
    pub unhedged: BTreeMap<String, Unh>,
    pub open_orders: BTreeMap<String, Value>,
    pub pending: BTreeMap<String, Value>,
    #[serde(default)]
    pub session_dirty: bool,
    #[serde(flatten)] pub extra: BTreeMap<String, Value>,
}

/// Make an already-renamed journal durable (file data + directory entry). Called OFF the event loop by the
/// maker post worker immediately before the wire POST, so the write-ahead stays durable-before-send.
pub fn sync_journal(path: &std::path::Path) -> Result<(), String> {
    let res = (|| -> std::io::Result<()> {
        std::fs::File::open(path)?.sync_all()?;
        #[cfg(unix)]
        {
            let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or_else(|| std::path::Path::new("."));
            std::fs::File::open(dir)?.sync_all()?;
        }
        Ok(())
    })();
    res.map_err(|e| format!("journal fsync failed ({}): {}", path.display(), e))
}

pub struct PState { pub path: Option<PathBuf>, pub d: StateD, pub fsync: bool, pub saves: u64, pub last_save_err: Option<String>, pub save_faulted: Option<String> }

impl PState {
    pub fn load(path: Option<PathBuf>, venue: &str) -> Result<PState, String> {
        let mut d = StateD::default();
        if let Some(p) = &path {
            if p.exists() {
                let txt = std::fs::read_to_string(p).map_err(|_| format!("{} state file exists but cannot be read; refusing to trade ({})", venue, p.display()))?;
                d = serde_json::from_str(&txt).map_err(|_| format!("{} state file exists but cannot be read; refusing to trade ({})", venue, p.display()))?;
            }
        }
        let save_faulted = if d.session_dirty {
            Some(format!("unclean shutdown: session_dirty=true in {} state; verify losses/exposure before resuming", venue))
        } else {
            None
        };
        Ok(PState { path, d, fsync: true, saves: 0, last_save_err: None, save_faulted })
    }
    pub fn mem() -> PState { PState { path: None, d: StateD::default(), fsync: false, saves: 0, last_save_err: None, save_faulted: None } }
    /// Explicit recovery after affirmative reconciliation (never auto-cleared by an unrelated save).
    pub fn clear_save_fault(&mut self) { self.save_faulted = None; self.last_save_err = None; self.d.session_dirty = false; }
    /// Mark a verified clean shutdown (refuses to clear if a storage fault is latched).
    pub fn mark_clean_shutdown(&mut self) -> Result<(), String> {
        if let Some(err) = &self.save_faulted {
            return Err(format!("cannot mark clean shutdown while save_faulted: {}", err));
        }
        self.d.session_dirty = false;
        self.save_checked()
    }
    /// Atomic write (tmp + fsync + rename). Returns Err on any I/O failure so pre-send journal writes fail closed.
    pub fn save_checked(&mut self) -> Result<(), String> {
        self.saves += 1;
        let p = match &self.path { Some(p) => p.clone(), None => return Ok(()) };
        let tmp = p.with_extension("json.tmp");
        let txt = serde_json::to_string(&self.d).map_err(|e| format!("journal serialize: {}", e))?;
        let res = (|| -> std::io::Result<()> {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(txt.as_bytes())?;
            f.flush()?;
            if self.fsync { f.sync_all()?; }
            drop(f);
            std::fs::rename(&tmp, &p)?;
            #[cfg(unix)]
            if self.fsync {
                let dir = p.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or_else(|| std::path::Path::new("."));
                std::fs::File::open(dir)?.sync_all()?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => { self.last_save_err = None; Ok(()) }
            Err(e) => {
                let msg = format!("journal write failed ({}): {}", p.display(), e);
                self.last_save_err = Some(msg.clone());
                if self.save_faulted.is_none() { self.save_faulted = Some(msg.clone()); }
                Err(msg)
            }
        }
    }
    /// Atomic tmp+rename WITHOUT fsync. Still fails closed on any I/O error (and latches save_faulted).
    /// For maker binding/retirement (losing it only makes a restart more conservative) and for a maker
    /// reservation whose fsync is done by the post worker via sync_journal() before the wire POST.
    pub fn save_unsynced(&mut self) -> Result<(), String> {
        let prev = self.fsync;
        self.fsync = false;
        let r = self.save_checked();
        self.fsync = prev;
        r
    }
    /// Best-effort save for non-pre-send metadata updates (records error in `last_save_err`).
    pub fn save(&mut self) {
        let _ = self.save_checked();
    }
    /// Atomic write (tmp + rename) skipping `sync_all()` when `fast == true`, for post-reply cleanup on the hot path.
    /// Pre-send journals MUST always use `save_checked()` (with full fsync).
    pub fn save_post(&mut self, fast: bool) {
        if !fast { self.save(); return; }
        let prev = self.fsync;
        self.fsync = false;
        let _ = self.save_checked();
        self.fsync = prev;
    }
    pub fn roll(&mut self, et_day: &str) {
        if self.d.day.as_deref() != Some(et_day) { self.d.day = Some(et_day.to_string()); self.d.orders_today = 0; self.d.losses_today = 0.0; }
    }
    pub fn unhedged_total(&self) -> f64 { self.d.unhedged.values().map(|v| v.usd).sum() }
    pub fn overdue(&self, max_s: f64, now: f64) -> Vec<String> { self.d.unhedged.iter().filter(|(_, v)| now - v.since > max_s).map(|(k, _)| k.clone()).collect() }
}

#[cfg(test)]
mod pstate_durability_tests {
    use super::*;

    #[test]
    fn save_checked_fails_closed_on_missing_dir() {
        let bad_path = PathBuf::from("nonexistent_pm_rust_dir_99999").join("sub").join("state.json");
        let mut st = PState::load(Some(bad_path), "TEST").unwrap();
        let err = st.save_checked().expect_err("expected durable write error");
        assert!(err.contains("journal write failed"), "unexpected err: {}", err);
        assert!(st.last_save_err.is_some());
    }

    #[test]
    fn save_post_fast_preserves_fsync_flag() {
        let mut st = PState::mem();
        st.fsync = true;
        st.save_post(true);
        assert!(st.fsync, "save_post(true) must restore fsync flag");
        assert_eq!(st.saves, 1);
    }
}
