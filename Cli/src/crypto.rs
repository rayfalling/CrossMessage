//! Token generation and verifier helpers for `cmctl`.
//!
//! The Hub never stores raw tokens: it stores `HMAC-SHA-256(pepper, token)`.
//! `cmctl` computes the same verifier when it appends a record to the config.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::{Digest, Sha256};

/// Prefix of a protocol v2 role token.
pub const ROLE_TOKEN_PREFIX: &str = "cm2_";

/// Prefix of a machine-bound proxy token.
pub const PROXY_TOKEN_PREFIX: &str = "cmp_";

/// Raw bytes behind every generated token.
const TOKEN_BYTES: usize = 32;

fn random_bytes() -> [u8; TOKEN_BYTES] {
    let mut bytes = [0u8; TOKEN_BYTES];
    rand::rng().fill_bytes(&mut bytes);
    bytes
}

/// A fresh `cm2_` role token (32 random bytes, base64url without padding).
pub fn new_role_token() -> String {
    format!(
        "{ROLE_TOKEN_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(random_bytes())
    )
}

/// A fresh `cmp_` proxy token (32 random bytes, base64url without padding).
pub fn new_proxy_token() -> String {
    format!(
        "{PROXY_TOKEN_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(random_bytes())
    )
}

/// A fresh shared/global token: 32 random bytes as 64 lowercase hex characters.
pub fn new_shared_token() -> String {
    hex::encode(random_bytes())
}

/// `HMAC-SHA-256(pepper, token)` as lowercase hex.
pub fn credential_hash(pepper: &str, token: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(pepper.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(token.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// SHA-256 of an arbitrary byte string as lowercase hex.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_lower_hex(value: &str) -> bool {
        value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    }

    #[test]
    fn role_tokens_are_prefixed_and_random() {
        let first = new_role_token();
        let second = new_role_token();
        assert!(first.starts_with(ROLE_TOKEN_PREFIX));
        assert_eq!(first.len(), ROLE_TOKEN_PREFIX.len() + 43);
        assert_ne!(first, second);
    }

    #[test]
    fn proxy_tokens_are_prefixed_and_random() {
        let first = new_proxy_token();
        let second = new_proxy_token();
        assert!(first.starts_with(PROXY_TOKEN_PREFIX));
        assert_eq!(first.len(), PROXY_TOKEN_PREFIX.len() + 43);
        assert_ne!(first, second);
    }

    #[test]
    fn shared_tokens_are_64_hex_characters() {
        let token = new_shared_token();
        assert_eq!(token.len(), 64);
        assert!(is_lower_hex(&token));
    }

    #[test]
    fn hmac_is_stable_and_pepper_dependent() {
        let token = new_role_token();
        let first = credential_hash("pepper-one", &token);
        let second = credential_hash("pepper-one", &token);
        let other = credential_hash("pepper-two", &token);
        assert_eq!(first, second);
        assert_ne!(first, other);
        assert_eq!(first.len(), 64);
        assert!(is_lower_hex(&first));
    }
}
