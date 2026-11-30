//! Trust policies, role tokens, proxy tokens, and session binding (v2 revision).
//!
//! Authentication answers *which role* a connection may use and, in
//! `credential` mode, *which session* owns an address. Authorization is no
//! longer a second grant: connecting is registration, and the operator CLI is
//! the only token/proxy administrator.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

/// Role token prefix (`cm2_`).
pub const TOKEN_PREFIX: &str = "cm2_";
/// Proxy token prefix (`cmp_`).
pub const PROXY_PREFIX: &str = "cmp_";

/// Trust policy selected in `[auth].trust`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Trust {
    /// One global token; every connection is a leader.
    #[default]
    Shared,
    /// CLI-issued role tokens; the token role is a ceiling.
    Credential,
}

/// Wire roles. `Member` can message, use rooms/files, rename itself, and look
/// up; `Leader` additionally creates and wakes sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    #[default]
    Member,
    Leader,
    /// Legacy 2026-11-29 draft role. Mapped to `Member` on the wire.
    #[serde(rename = "agent")]
    Agent,
    /// Legacy 2026-11-29 draft role. Mapped to `Leader` on the wire.
    Host,
    /// Legacy 2026-11-29 draft role. Mapped to `Leader` on the wire.
    Admin,
}

impl Role {
    /// Collapse legacy roles to the two revision roles.
    pub fn effective(self) -> Role {
        match self {
            Role::Member | Role::Agent => Role::Member,
            Role::Leader | Role::Host | Role::Admin => Role::Leader,
        }
    }

    pub fn is_leader(self) -> bool {
        self.effective() == Role::Leader
    }

    /// The lower of two effective roles. A session may lower its token role,
    /// never raise it.
    pub fn ceiling(self, requested: Option<Role>) -> Role {
        let base = self.effective();
        match requested {
            Some(role) if role.effective() == Role::Member => Role::Member,
            _ => base,
        }
    }
}

/// A persisted role-token verifier. The raw token is never stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRecord {
    /// CLI management id (UUIDv7).
    pub id: Uuid,
    pub role: Role,
    /// Hex HMAC-SHA-256(pepper, raw token).
    pub hmac_sha256: String,
    #[serde(default)]
    pub revoked: bool,
}

/// A persisted proxy-token verifier, bound to a machine code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyRecord {
    pub id: Uuid,
    pub machine: String,
    pub machine_code: String,
    /// Hex HMAC-SHA-256(pepper, raw proxy token).
    pub hmac_sha256: String,
    #[serde(default)]
    pub revoked: bool,
}

/// The live authentication state. It is swapped by `cmctl reload`; the
/// configuration file remains the single source of truth.
#[derive(Debug, Clone)]
pub struct AuthState {
    pub trust: Trust,
    pub token: String,
    pub pepper: String,
    pub tokens: Vec<TokenRecord>,
    pub proxies: Vec<ProxyRecord>,
}

impl AuthState {
    pub fn from_parts(
        trust: Trust,
        token: impl Into<String>,
        pepper: impl Into<String>,
        tokens: Vec<TokenRecord>,
        proxies: Vec<ProxyRecord>,
    ) -> Self {
        Self {
            trust,
            token: token.into(),
            pepper: pepper.into(),
            tokens,
            proxies,
        }
    }

    pub fn find_token(&self, raw: &str) -> Option<&TokenRecord> {
        let hash = credential_hash(&self.pepper, raw);
        self.tokens
            .iter()
            .find(|record| ct_eq_hash(&record.hmac_sha256, &hash))
    }

    pub fn find_proxy(&self, raw: &str) -> Option<&ProxyRecord> {
        let hash = credential_hash(&self.pepper, raw);
        self.proxies
            .iter()
            .find(|record| ct_eq_hash(&record.hmac_sha256, &hash))
    }
}

/// Result of authenticating a WebSocket hello.
#[derive(Debug, Clone)]
pub enum AuthKind {
    /// The shared global token.
    Shared,
    /// A role token.
    Token(TokenRecord),
    /// A proxy token on `/ws/proxy`.
    Proxy(ProxyRecord),
}

impl AuthKind {
    pub fn role(&self) -> Role {
        match self {
            AuthKind::Shared => Role::Leader,
            AuthKind::Token(record) => record.role.effective(),
            AuthKind::Proxy(_) => Role::Member,
        }
    }

    /// The role granted by the token itself, before lineage downgrade.
    pub fn token_role(&self) -> Role {
        self.role()
    }

    pub fn is_proxy(&self) -> bool {
        matches!(self, AuthKind::Proxy(_))
    }
}

/// Authenticated HTTP caller.
#[derive(Debug, Clone)]
pub struct AuthIdentity {
    pub role: Role,
    pub agent_id: Option<Uuid>,
    pub shared: bool,
}

impl AuthIdentity {
    pub fn shared_leader() -> Self {
        Self {
            role: Role::Leader,
            agent_id: None,
            shared: true,
        }
    }

    pub fn from_token(record: &TokenRecord) -> Self {
        Self {
            role: record.role.effective(),
            agent_id: None,
            shared: false,
        }
    }

    pub fn is_leader(&self) -> bool {
        self.role.is_leader()
    }
}

/// Legacy per-agent credential record. It is no longer issued or checked; it
/// remains only so old rows can be read and migrated by the operator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRecord {
    pub hash: String,
    #[serde(default)]
    pub agent_id: Option<Uuid>,
    #[serde(default)]
    pub address: Option<String>,
    pub role: Role,
    pub created_at: i64,
    #[serde(default)]
    pub expires_at: Option<i64>,
    #[serde(default)]
    pub revoked: bool,
}

impl CredentialRecord {
    pub fn is_active(&self, now: i64) -> bool {
        !self.revoked && self.expires_at.is_none_or(|expires| expires > now)
    }
}

/// Legacy authorization record. The revision removed the second grant; the
/// type remains for reading old data only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthorizationOrigin {
    HostLaunch,
    UserGrant,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationRecord {
    pub agent_id: Uuid,
    pub authorized_at: i64,
    pub authorized_by: String,
    pub origin: AuthorizationOrigin,
    #[serde(default)]
    pub revoked_at: Option<i64>,
}

impl AuthorizationRecord {
    pub fn is_active(&self) -> bool {
        self.revoked_at.is_none()
    }
}

/// Generate a new raw token with the given prefix (32 random bytes).
pub fn new_token(prefix: &str) -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    format!("{prefix}{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// Generate a role token (`cm2_...`).
pub fn new_credential() -> String {
    new_token(TOKEN_PREFIX)
}

/// Generate a proxy token (`cmp_...`).
pub fn new_proxy_token() -> String {
    new_token(PROXY_PREFIX)
}

/// HMAC-SHA-256 of a raw token under the server pepper, as lowercase hex.
pub fn credential_hash(pepper: &str, credential: &str) -> String {
    hmac_hex(pepper, credential)
}

fn hmac_hex(pepper: &str, value: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(pepper.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(value.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Session-id binding hash. Domain-separated from token hashes.
pub fn session_hash(pepper: &str, session_id: &str) -> String {
    hmac_hex(pepper, &format!("session:{session_id}"))
}

/// Headless session-secret binding hash. Domain-separated from token hashes.
pub fn secret_hash(pepper: &str, secret: &str) -> String {
    hmac_hex(pepper, &format!("secret:{secret}"))
}

/// A stored verifier is 64 lowercase hex characters.
pub fn is_hash_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// Constant-time comparison for hex verifiers.
pub fn ct_eq_hash(a: &str, b: &str) -> bool {
    crate::util::ct_eq_str(a, b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_random_and_prefixed() {
        let a = new_credential();
        let b = new_credential();
        assert!(a.starts_with(TOKEN_PREFIX));
        assert!(b.starts_with(TOKEN_PREFIX));
        assert_eq!(a.len(), TOKEN_PREFIX.len() + 43);
        assert_ne!(a, b);
        assert!(new_proxy_token().starts_with(PROXY_PREFIX));
    }

    #[test]
    fn hmacs_are_stable_and_pepper_dependent() {
        let token = new_credential();
        let a = credential_hash("pepper-one", &token);
        let b = credential_hash("pepper-one", &token);
        let c = credential_hash("pepper-two", &token);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(is_hash_hex(&a));
        assert!(ct_eq_hash(&a, &b));
        assert!(!ct_eq_hash(&a, &c));
    }

    #[test]
    fn session_and_secret_hashes_are_domain_separated() {
        let session = session_hash("pepper", "abc");
        let secret = secret_hash("pepper", "abc");
        assert_ne!(session, secret);
        assert_ne!(session, credential_hash("pepper", "abc"));
    }

    #[test]
    fn roles_only_lower() {
        assert_eq!(Role::Leader.ceiling(Some(Role::Member)), Role::Member);
        assert_eq!(Role::Member.ceiling(Some(Role::Leader)), Role::Member);
        assert_eq!(Role::Leader.ceiling(None), Role::Leader);
        assert_eq!(Role::Member.ceiling(None), Role::Member);
    }
}
