//! Naive ET timestamps as i64 microseconds (same clock the Python trader uses: recv_et strings, no zone).
pub type Ts = i64;
pub const US: i64 = 1;
pub const MS: i64 = 1_000;
pub const SEC: i64 = 1_000_000;

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[inline]
fn num(b: &[u8]) -> Option<i64> {
    let mut v = 0i64;
    if b.is_empty() { return None; }
    for &c in b { if !c.is_ascii_digit() { return None; } v = v * 10 + (c - b'0') as i64; }
    Some(v)
}

/// "YYYY-MM-DD HH:MM:SS[.f{1,6}]" -> micros. Mirrors sim.parse_ts (strip; empty -> None).
pub fn parse_ts(s: &str) -> Option<Ts> {
    let s = s.trim();
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || b[10] != b' ' || b[13] != b':' || b[16] != b':' { return None; }
    let (y, mo, d) = (num(&b[0..4])?, num(&b[5..7])?, num(&b[8..10])?);
    let (h, mi, se) = (num(&b[11..13])?, num(&b[14..16])?, num(&b[17..19])?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || se > 59 { return None; }
    let mut frac = 0i64;
    if b.len() > 19 {
        if b[19] != b'.' { return None; }
        let f = &b[20..];
        if f.is_empty() || f.len() > 6 { return None; }
        frac = num(f)? * 10i64.pow((6 - f.len()) as u32);
    }
    Some(((days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + se) * SEC) + frac)
}

pub fn parts(t: Ts) -> (i64, i64, i64, i64, i64, i64, i64) {
    let days = t.div_euclid(86400 * SEC);
    let rem = t.rem_euclid(86400 * SEC);
    let (y, m, d) = civil_from_days(days);
    let s = rem / SEC;
    (y, m, d, s / 3600, (s / 60) % 60, s % 60, rem % SEC)
}

/// strftime("%Y-%m-%d %H:%M:%S.%f")
pub fn fmt_us(t: Ts) -> String {
    let (y, m, d, h, mi, s, us) = parts(t);
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}", y, m, d, h, mi, s, us)
}
/// strftime(TS_FMT)[:-3]
pub fn fmt_ms(t: Ts) -> String { let s = fmt_us(t); s[..s.len() - 3].to_string() }
/// "%Y-%m-%d %H:%M:%S"
pub fn fmt_s(t: Ts) -> String { fmt_us(t)[..19].to_string() }
pub fn date_str(t: Ts) -> String { fmt_us(t)[..10].to_string() }
/// days since epoch (for regime / day keys)
pub fn day(t: Ts) -> i64 { t.div_euclid(86400 * SEC) }
pub fn ymd_day(y: i64, m: i64, d: i64) -> i64 { days_from_civil(y, m, d) }
/// trade id prefix: strftime("%Y%m%d%H%M%S%f")[:17]
pub fn id_prefix(t: Ts) -> String {
    let (y, m, d, h, mi, s, us) = parts(t);
    let full = format!("{:04}{:02}{:02}{:02}{:02}{:02}{:06}", y, m, d, h, mi, s, us);
    full[..17].to_string()
}
pub fn secs(dt: Ts) -> f64 { dt as f64 / SEC as f64 }
pub fn from_secs_f(s: f64) -> Ts { (s * SEC as f64).round() as Ts }
pub fn from_ms_f(ms: f64) -> Ts { (ms * MS as f64).round() as Ts }

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn roundtrip() {
        let t = parse_ts("2026-12-14 13:54:02.123").unwrap();
        assert_eq!(fmt_us(t), "2026-12-14 13:54:02.123000");
        assert_eq!(fmt_ms(t), "2026-12-14 13:54:02.123");
        assert_eq!(id_prefix(t), "20261214135402123");
        assert_eq!(parse_ts("2026-12-14 13:54:02").unwrap() + 123 * MS, t);
        assert!(parse_ts("").is_none());
        assert!(parse_ts("recv_et").is_none());
        assert_eq!(day(parse_ts("2027-01-01 00:00:00").unwrap()), ymd_day(2027, 1, 1));
    }
}

// ---------------- UTC <-> America/New_York (US DST rules since 2007)
fn nth_sunday(y: i64, m: i64, n: i64) -> i64 {
    // day-of-month of the nth Sunday
    let d1 = days_from_civil(y, m, 1);
    let wd = (d1 + 4).rem_euclid(7); // 0 = Sunday (1970-01-01 was Thursday)
    let first = if wd == 0 { 1 } else { 8 - wd };
    first + 7 * (n - 1)
}
/// UTC epoch micros -> naive ET micros
pub fn utc_to_et(t_utc: Ts) -> Ts {
    let (y, ..) = parts(t_utc);
    let start = (days_from_civil(y, 3, nth_sunday(y, 3, 2)) * 86400 + 7 * 3600) * SEC; // 2am EST = 07:00 UTC
    let end = (days_from_civil(y, 11, nth_sunday(y, 11, 1)) * 86400 + 6 * 3600) * SEC;   // 2am EDT = 06:00 UTC
    let off = if t_utc >= start && t_utc < end { 4 } else { 5 };
    t_utc - off * 3600 * SEC
}
pub fn et_to_utc(t_et: Ts) -> Ts {
    let guess = t_et + 5 * 3600 * SEC;
    let t1 = t_et + 4 * 3600 * SEC;
    if utc_to_et(t1) == t_et { t1 } else { guess }
}
pub fn now_utc() -> Ts { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_micros() as Ts).unwrap_or(0) }
pub fn now_et() -> Ts { utc_to_et(now_utc()) }
/// "2026-12-14T22:00:00Z" / "+00:00" / fractional -> UTC micros
pub fn parse_iso_utc(s: &str) -> Option<Ts> {
    let s = s.trim();
    let (body, off_s) = if let Some(b) = s.strip_suffix('Z') { (b, 0i64) } else if s.len() > 6 && (s.as_bytes()[s.len() - 6] == b'+' || s.as_bytes()[s.len() - 6] == b'-') && s.as_bytes()[s.len() - 3] == b':' {
        let sign = if s.as_bytes()[s.len() - 6] == b'-' { -1 } else { 1 };
        let h: i64 = s[s.len() - 5..s.len() - 3].parse().ok()?; let m: i64 = s[s.len() - 2..].parse().ok()?;
        (&s[..s.len() - 6], sign * (h * 3600 + m * 60))
    } else { (s, 0) };
    let mut b = body.replacen('T', " ", 1);
    if let Some(dot) = b.find('.') { if b.len() - dot - 1 > 6 { b.truncate(dot + 7); } }
    parse_ts(&b).map(|t| t - off_s * SEC)
}
#[cfg(test)]
mod tz { use super::*;
    #[test] fn dst() {
        let w = parse_iso_utc("2026-12-14T22:00:00Z").unwrap(); assert_eq!(fmt_s(utc_to_et(w)), "2026-12-14 17:00:00");
        let s = parse_iso_utc("2026-07-01T16:00:00.123456789Z").unwrap(); assert_eq!(fmt_ms(utc_to_et(s)), "2026-07-01 12:00:00.123");
        assert_eq!(et_to_utc(utc_to_et(w)), w);
        assert_eq!(parse_iso_utc("2026-12-14T17:00:00-05:00").unwrap(), w);
    }
}
