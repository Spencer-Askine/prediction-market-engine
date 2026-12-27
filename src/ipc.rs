//! Local channel to the Python side: JSON lines, one event per line, same record fields as the Python trader's
//! trade/settle records (notify.py routing keys: outcome, kalshi_mode/pm_mode, expected_pnl, ...).
//! Sinks: an append-only file the Python side tails, and/or a localhost TCP line stream. No secrets are ever written.
use crate::engine::Event;
use std::io::Write;

pub struct Sink { file: Option<std::io::BufWriter<std::fs::File>>, pub mode: String, pub source: String }

impl Sink {
    pub fn file(path: &str, mode: &str) -> std::io::Result<Sink> {
        let f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Sink { file: Some(std::io::BufWriter::new(f)), mode: mode.into(), source: "pm-rust".into() })
    }
    pub fn null() -> Sink { Sink { file: None, mode: "paper".into(), source: "pm-rust".into() } }
    pub fn line(&self, ev: &Event) -> String {
        let (kind, body) = match ev {
            Event::Trade(r) => ("trade", r.to_json()), Event::Settle(r) => ("settle", r.to_json()), Event::Order(r) => ("order", r.to_json()),
            Event::Halt(m) => ("halt", serde_json::Value::String(m.clone())), Event::WouldHaltGross(m) => ("would_halt_gross", serde_json::Value::String(m.clone())),
        };
        serde_json::json!({"kind": kind, "mode": self.mode, "source": self.source, "rec": body}).to_string()
    }
    pub fn emit(&mut self, evs: &[Event]) {
        if evs.is_empty() { return; }
        let lines: Vec<String> = evs.iter().map(|e| self.line(e)).collect();
        if let Some(f) = self.file.as_mut() { for l in lines { let _ = writeln!(f, "{}", l); } let _ = f.flush(); }
    }
}
