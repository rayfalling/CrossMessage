//! Per-agent credentials and authorization records (protocol v2, G4).

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

use crate::util::now_ms;

/// Credential prefix for v2 per-agent secrets.
pub const CREDENTIAL_PREFIX: &str = "cm2_";

/// Authentication mode selected in `[auth].mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthMode {
    /// v1 shared token only.
    #[default]
    Shared,
    /// Shared token for v1 semantics plus per-agent credentials for v2.
    Dual,
    /// Per-agent credentials only; protocol 1 is rejected.
    PerAgent,
}

/// What a credential is allowed to do. Authentication is not authorization:
/// a session still needs an [`AuthorizationRecord`] for lookup/wake/create.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Agent,
    Host,
    Admin,
}

impl Role {
    pub fn is_admin(self) -> bool {
        matches!(self, Role::Admin)
    }
}

/// Persisted credential verifier. The raw credential is never stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRecord {
    /// Hex HMAC-SHA-256(pepper, credential).
    pub hash: String,
    /// Stable agent id once bound. `None` until the first successful hello.
    #[serde(default)]
    pub agent_id: Option<Uuid>,
    /// Address metadata, updated by rename. Not the binding key.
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

/// Why an agent is authorized to use lookup/wake/create.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthorizationOrigin {
    /// Launched by a remote host at the user's/admin's request.
    HostLaunch,
    /// An operator explicitly registered an already-running session.
    UserGrant,
}

/// Explicit user/admin grant. A credential alone is not authorization.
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

/// Result of authenticating a WebSocket hello or HTTP bearer token.
#[derive(Debug, Clone)]
pub enum AuthKind {
    /// v1 shared token, or a v2 connection that presented it in dual mode.
    Shared,
    /// Per-agent credential.
    Credential(CredentialRecord),
}

/// Authenticated HTTP caller.
#[derive(Debug, Clone)]
pub struct AuthIdentity {
    pub role: Role,
    pub agent_id: Option<Uuid>,
    pub shared: bool,
}

impl AuthIdentity {
    pub fn shared_admin() -> Self {
        Self {
            role: Role::Admin,
            agent_id: None,
            shared: true,
        }
    }

    pub fn from_credential(record: &CredentialRecord) -> Self {
        Self {
            role: record.role,
            agent_id: record.agent_id,
            shared: false,
        }
    }

    pub fn is_admin(&self) -> bool {
        self.role.is_admin()
    }
}

/// Generate a new raw credential (`cm2_` plus 32 random bytes, base64url).
pub fn new_credential() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    format!("{CREDENTIAL_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// HMAC-SHA-256 of a raw credential under the server pepper, as lowercase hex.
pub fn credential_hash(pepper: &str, credential: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(pepper.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(credential.as_bytes());
    hex::encode(mac.finalize().into_bytes())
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

/// Fresh authorization record for a user/admin grant.
pub fn authorization_now(
    agent_id: Uuid,
    authorized_by: impl Into<String>,
    origin: AuthorizationOrigin,
) -> AuthorizationRecord {
    AuthorizationRecord {
        agent_id,
        authorized_at: now_ms(),
        authorized_by: authorized_by.into(),
        origin,
        revoked_at: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_random_and_prefixed() {
        let a = new_credential();
        let b = new_credential();
        assert!(a.starts_with(CREDENTIAL_PREFIX));
        assert_eq!(a.len(), CREDENTIAL_PREFIX.len() + 43);
        assert_ne!(a, b);
    }

    #[test]
    fn hmac_is_stable_and_pepper_dependent() {
        let cred = new_credential();
        let a = credential_hash("pepper-one", &cred);
        let b = credential_hash("pepper-one", &cred);
        let c = credential_hash("pepper-two", &cred);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(is_hash_hex(&a));
        assert!(ct_eq_hash(&a, &b));
        assert!(!ct_eq_hash(&a, &c));
    }

    #[test]
    fn expired_and_revoked_records_are_inactive() {
        let mut record = CredentialRecord {
            hash: "0".repeat(64),
            agent_id: None,
            address: None,
            role: Role::Agent,
            created_at: 0,
            expires_at: Some(100),
            revoked: false,
        };
        assert!(record.is_active(99));
        assert!(!record.is_active(100));
        record.expires_at = None;
        record.revoked = true;
        assert!(!record.is_active(0));
    }
}
