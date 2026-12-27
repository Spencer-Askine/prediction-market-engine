//! Logger stream CSV -> Rows (replay only; live never reads the CSV). Mirrors run.parse_lines / sim.Row.from_fields.
use crate::fees::Venue;
use crate::row::{Interner, Leg, Row};
use crate::tm;

pub struct Idx { pub recv: usize, pub cat: usize, pub event: usize, pub start: usize, pub va: usize, pub sa: usize, pub pa: usize, pub za: usize,
    pub vb: usize, pub sb: usize, pub pb: usize, pub zb: usize, pub mid: usize, pub ktk: Option<usize>, pub pslug: Option<usize>, pub vts: Option<usize>, pub need: usize }

impl Idx {
    pub fn from_header(h: &[&str]) -> Result<Idx, String> {
        let pos = |k: &str| h.iter().position(|x| x.trim() == k);
        let req = |k: &str| pos(k).ok_or_else(|| format!("stream CSV is missing column {}", k));
        let mut i = Idx { recv: req("recv_et")?, cat: req("category")?, event: req("event")?, start: req("start_et")?, va: req("legA_venue")?, sa: req("legA_side")?,
            pa: req("legA_price")?, za: req("legA_size")?, vb: req("legB_venue")?, sb: req("legB_side")?, pb: req("legB_price")?, zb: req("legB_size")?,
            mid: req("match_id")?, ktk: pos("kalshi_ticker"), pslug: pos("pm_us_slug"), vts: pos("venue_ts"), need: 0 };
        i.need = *[i.recv, i.cat, i.event, i.start, i.va, i.sa, i.pa, i.za, i.vb, i.sb, i.pb, i.zb, i.mid].iter().max().unwrap();
        Ok(i)
    }
}

fn ff(s: &str) -> Option<f64> { s.trim().parse::<f64>().ok() }

pub fn row_from_fields(f: &[&str], ix: &Idx, strs: &mut Interner) -> Option<Row> {
    if f.len() <= ix.need || f[ix.recv] == "recv_et" { return None; }
    let t = tm::parse_ts(f[ix.recv])?;
    let st_s = f[ix.start];
    let start = if st_s.is_empty() { None } else { tm::parse_ts(st_s) };
    let mid = if f[ix.mid].is_empty() { format!("{}|{}", f[ix.event], st_s) } else { f[ix.mid].to_string() };
    let ids_k = ix.ktk.and_then(|i| f.get(i)).filter(|s| !s.is_empty()).map(|s| strs.id(s));
    let ids_pm = ix.pslug.and_then(|i| f.get(i)).filter(|s| !s.is_empty()).map(|s| strs.id(s));
    Some(Row {
        t, category: strs.id(f[ix.cat]), event: strs.id(f[ix.event]), start,
        a: Leg { venue: Venue::parse(f[ix.va]), side: strs.id(f[ix.sa]), px: ff(f[ix.pa]), size: ff(f[ix.za]) },
        b: Leg { venue: Venue::parse(f[ix.vb]), side: strs.id(f[ix.sb]), px: ff(f[ix.pb]), size: ff(f[ix.zb]) },
        m: strs.id(&mid), ids_kalshi: ids_k, ids_pm, venue_ts: ix.vts.and_then(|i| f.get(i)).and_then(|s| tm::parse_ts(s)),
    })
}

/// RFC-4180 split of one CSV line without allocating for unquoted fields (stream lines quote only free-text columns).
pub fn split_csv(line: &str) -> Vec<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;
    let b = line.as_bytes();
    let mut out = Vec::with_capacity(32);
    let mut i = 0;
    loop {
        if i < b.len() && b[i] == b'"' {
            let mut s = String::new();
            i += 1;
            let mut st = i;
            while i < b.len() {
                if b[i] == b'"' {
                    s.push_str(&line[st..i]);
                    if i + 1 < b.len() && b[i + 1] == b'"' { s.push('"'); i += 2; st = i; continue; }
                    i += 1; break;
                }
                i += 1;
            }
            if i > b.len() { i = b.len(); }
            // anything after the closing quote up to the comma is kept verbatim (csv module behaviour)
            let e = line[i..].find(',').map(|k| i + k).unwrap_or(b.len());
            s.push_str(&line[i..e]);
            out.push(Cow::Owned(s));
            if e >= b.len() { break; }
            i = e + 1;
        } else {
            let e = line[i..].find(',').map(|k| i + k).unwrap_or(b.len());
            out.push(Cow::Borrowed(&line[i..e]));
            if e >= b.len() { break; }
            i = e + 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_matches_csv_crate() {
        for l in ["a,b,,c", "x,\"q, \"\"z\"\" w\",y", "\"\",1", "end,", ",\"a,b\""] {
            let mut r = csv::ReaderBuilder::new().has_headers(false).flexible(true).from_reader(l.as_bytes());
            let mut rec = csv::StringRecord::new(); r.read_record(&mut rec).unwrap();
            let want: Vec<&str> = rec.iter().collect();
            let got: Vec<String> = split_csv(l).into_iter().map(|c| c.into_owned()).collect();
            assert_eq!(got, want, "{}", l);
        }
    }
}
