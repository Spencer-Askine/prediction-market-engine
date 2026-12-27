//! Request signing. Both venues sign  ts_ms + METHOD + path(without query)  and send base64(signature).
//! Kalshi: Ed25519 or RSA-PSS(SHA-256, salt = digest length) from an unencrypted PEM; Polymarket US: Ed25519 from a
//! base64 seed (32 or 64 bytes). Keys are read once, never printed; Debug hides them.
use base64::Engine as _;

use ed25519_dalek::Signer as _;

pub enum Key { Ed(ed25519_dalek::SigningKey), Rsa(Box<ring::rsa::KeyPair>, ring::rand::SystemRandom) }

pub struct Signer { kid: String, key: Key, hdr: [&'static str; 3] }
impl std::fmt::Debug for Signer { fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "<signer: secrets hidden>") } }

pub const KALSHI_HDR: [&str; 3] = ["KALSHI-ACCESS-KEY", "KALSHI-ACCESS-TIMESTAMP", "KALSHI-ACCESS-SIGNATURE"];
pub const PM_HDR: [&str; 3] = ["X-PM-Access-Key", "X-PM-Timestamp", "X-PM-Signature"];

impl Signer {
    pub fn kalshi_from_pem(key_id: &str, pem: &str) -> Result<Signer, String> {
        let kid = key_id.trim().to_string();
        if kid.is_empty() { return Err("Kalshi key id file is empty".into()); }
        if let Ok(k) = ed25519_dalek::SigningKey::from_pkcs8_pem(pem) { return Ok(Signer { kid, key: Key::Ed(k), hdr: KALSHI_HDR }); }
        use rsa::pkcs1::DecodeRsaPrivateKey;
        use rsa::pkcs8::DecodePrivateKey as _;
        let rk = rsa::RsaPrivateKey::from_pkcs8_pem(pem).or_else(|_| rsa::RsaPrivateKey::from_pkcs1_pem(pem))
            .map_err(|_| "Kalshi private key is not an unencrypted Ed25519 or RSA PEM".to_string())?;
        // parse with the rsa crate (PKCS#1 or PKCS#8 PEM), sign with ring (assembly RSA, ~3-5x faster than pure Rust)
        use rsa::pkcs8::EncodePrivateKey as _;
        let der = rk.to_pkcs8_der().map_err(|_| "Kalshi RSA key could not be re-encoded".to_string())?;
        let kp = ring::rsa::KeyPair::from_pkcs8(der.as_bytes()).map_err(|_| "Kalshi RSA key rejected (need >= 2048 bits)".to_string())?;
        Ok(Signer { kid, key: Key::Rsa(Box::new(kp), ring::rand::SystemRandom::new()), hdr: KALSHI_HDR })
    }
    pub fn pm_from_b64(key_id: &str, secret_b64: &str) -> Result<Signer, String> {
        let kid = key_id.trim().to_string();
        if kid.is_empty() { return Err("Polymarket US key id file is empty".into()); }
        let clean: String = secret_b64.split_whitespace().collect();
        let raw = base64::engine::general_purpose::STANDARD.decode(clean).map_err(|_| "Polymarket US secret key is not valid base64".to_string())?;
        if raw.len() != 32 && raw.len() != 64 { return Err("Polymarket US secret key has an unexpected length (want 32 or 64 bytes)".into()); }
        let mut seed = [0u8; 32]; seed.copy_from_slice(&raw[..32]);
        Ok(Signer { kid, key: Key::Ed(ed25519_dalek::SigningKey::from_bytes(&seed)), hdr: PM_HDR })
    }
    pub fn is_ed(&self) -> bool { matches!(self.key, Key::Ed(_)) }
    /// Ed25519 public key (not secret); used by the local mock servers to verify signatures.
    pub fn ed_public(&self) -> Option<ed25519_dalek::VerifyingKey> { match &self.key { Key::Ed(k) => Some(k.verifying_key()), _ => None } }
    /// base64 signature of ts_ms + METHOD + path (query stripped)
    pub fn sign(&self, ts_ms: u64, method: &str, path: &str) -> String {
        let p = path.split('?').next().unwrap_or(path);
        let mut msg = Vec::with_capacity(20 + method.len() + p.len());
        msg.extend_from_slice(ts_ms.to_string().as_bytes());
        msg.extend_from_slice(method.to_ascii_uppercase().as_bytes());
        msg.extend_from_slice(p.as_bytes());
        let sig: Vec<u8> = match &self.key {
            Key::Ed(k) => k.sign(&msg).to_bytes().to_vec(),
            Key::Rsa(k, rng) => { let mut sig = vec![0u8; k.public().modulus_len()]; k.sign(&ring::signature::RSA_PSS_SHA256, rng, &msg, &mut sig).expect("rsa sign"); sig }
        };
        base64::engine::general_purpose::STANDARD.encode(sig)
    }
    /// The three auth headers, appended as raw HTTP header lines.
    pub fn write_headers(&self, out: &mut Vec<u8>, ts_ms: u64, method: &str, path: &str) {
        let sig = self.sign(ts_ms, method, path);
        for (k, v) in [(self.hdr[0], self.kid.as_str()), (self.hdr[1], &ts_ms.to_string()), (self.hdr[2], &sig)] {
            out.extend_from_slice(k.as_bytes()); out.extend_from_slice(b": "); out.extend_from_slice(v.as_bytes()); out.extend_from_slice(b"\r\n");
        }
    }
    /// Same three header lines from a signature made earlier (see SigCache).
    pub fn write_headers_presigned(&self, out: &mut Vec<u8>, ts_ms: u64, sig: &str) {
        for (k, v) in [(self.hdr[0], self.kid.as_str()), (self.hdr[1], &ts_ms.to_string()), (self.hdr[2], sig)] {
            out.extend_from_slice(k.as_bytes()); out.extend_from_slice(b": "); out.extend_from_slice(v.as_bytes()); out.extend_from_slice(b"
");
        }
    }
    pub fn header_pairs(&self, ts_ms: u64, method: &str, path: &str) -> Vec<(String, String)> {
        vec![(self.hdr[0].into(), self.kid.clone()), (self.hdr[1].into(), ts_ms.to_string()), (self.hdr[2].into(), self.sign(ts_ms, method, path))]
    }
}

#[cfg(test)]
mod t {
    use super::*;
    #[test]
    fn pm_ed25519_sign_verifies() {
        let seed = [7u8; 32];
        let b64 = base64::engine::general_purpose::STANDARD.encode(seed);
        let s = Signer::pm_from_b64("kid-test", &b64).unwrap();
        let sig = s.sign(1765700000000, "post", "/v1/orders?x=1");
        let raw = base64::engine::general_purpose::STANDARD.decode(sig).unwrap();
        let vk = ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key();
        let sig = ed25519_dalek::Signature::from_slice(&raw).unwrap();
        use ed25519_dalek::Verifier;
        assert!(vk.verify(b"1765700000000POST/v1/orders", &sig).is_ok());
        assert_eq!(format!("{:?}", s), "<signer: secrets hidden>");
    }
    #[test]
    fn rejects_bad_keys() {
        assert!(Signer::pm_from_b64("", "AAAA").is_err());
        assert!(Signer::pm_from_b64("k", "AAAA").is_err());
        assert!(Signer::kalshi_from_pem("k", "not a pem").is_err());
    }
}

#[cfg(test)]
mod rsa_t {
    use super::*;
    #[test]
    fn ring_rsa_pss_verifies_with_rsa_crate() {
        use rsa::pkcs1::EncodeRsaPrivateKey;
        use rsa::signature::Verifier;
        let rk = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        let pem = rk.to_pkcs1_pem(Default::default()).unwrap();
        let s = Signer::kalshi_from_pem("kid", &pem).unwrap();
        assert!(!s.is_ed());
        let sig = base64::engine::general_purpose::STANDARD.decode(s.sign(1700000000123, "post", "/trade-api/v2/portfolio/orders?x=1")).unwrap();
        let vk = rsa::pss::VerifyingKey::<sha2::Sha256>::new(rk.to_public_key());
        let sig = rsa::pss::Signature::try_from(sig.as_slice()).unwrap();
        vk.verify(b"1700000000123POST/trade-api/v2/portfolio/orders", &sig).unwrap();
        assert_eq!(format!("{:?}", s), "<signer: secrets hidden>");
    }
}

/// Both venues sign only  ts + METHOD + path  (never the body), so the order-POST signature can be made in idle time.
/// refresh() runs off the hot path (timer); take() hands out a signature at most max_age_ms old, once (never reused).
/// Falls back to signing inline when the cache is empty or stale. Acceptance of a ~100 ms old timestamp must be checked on demo first.
pub struct SigCache { pub method: &'static str, pub path: &'static str, pub max_age_ms: u64, cur: Option<(u64, String)> }
impl SigCache {
    pub fn new(method: &'static str, path: &'static str, max_age_ms: u64) -> SigCache { SigCache { method, path, max_age_ms, cur: None } }
    pub fn refresh(&mut self, s: &Signer, now_ms: u64) {
        let stale = match &self.cur { None => true, Some((ts, _)) => now_ms.saturating_sub(*ts) * 2 >= self.max_age_ms };
        if stale { self.cur = Some((now_ms, s.sign(now_ms, self.method, self.path))); }
    }
    pub fn take(&mut self, s: &Signer, now_ms: u64) -> (u64, String) {
        match self.cur.take() {
            Some((ts, sig)) if now_ms >= ts && now_ms - ts <= self.max_age_ms => (ts, sig),
            _ => (now_ms, s.sign(now_ms, self.method, self.path)),
        }
    }
}

#[cfg(test)]
mod sigcache_t {
    use super::*;
    #[test]
    fn presigned_used_once_and_expires() {
        let s = Signer::pm_from_b64("kid", &base64::engine::general_purpose::STANDARD.encode([7u8; 32])).unwrap();
        let mut c = SigCache::new("POST", "/v1/orders", 100);
        c.refresh(&s, 1000);
        let (ts, sig) = c.take(&s, 1050);
        assert_eq!(ts, 1000); assert_eq!(sig, s.sign(1000, "POST", "/v1/orders"));
        let (ts2, _) = c.take(&s, 1060); assert_eq!(ts2, 1060); // used once -> signs inline
        c.refresh(&s, 2000);
        let (ts3, _) = c.take(&s, 2101); assert_eq!(ts3, 2101); // too old -> inline
    }
}
