//! Error types shared by the hub internals and the wire protocol.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Stable error codes on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidFrame,
    Unauthorized,
    UnknownAgent,
    AmbiguousAgent,
    NotJoined,
    TooLarge,
    RateLimited,
    UnsupportedCodec,
    ProtocolMismatch,
    AddressInUse,
    SessionMismatch,
    NotLeader,
    TokenRevoked,
    Kicked,
    NotWakeable,
    WorkspaceConflict,
    ProxyOffline,
    HarnessUnsupported,
    CredentialMismatch,
    CredentialExpired,
    CredentialRevoked,
    CredentialExists,
    NotAuthorized,
    NameTaken,
    AgentOnline,
    AlreadyOnline,
    RequestIdReused,
    HostOffline,
    Internal,
}

impl ErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorCode::InvalidFrame => "invalid_frame",
            ErrorCode::Unauthorized => "unauthorized",
            ErrorCode::UnknownAgent => "unknown_agent",
            ErrorCode::AmbiguousAgent => "ambiguous_agent",
            ErrorCode::NotJoined => "not_joined",
            ErrorCode::TooLarge => "too_large",
            ErrorCode::RateLimited => "rate_limited",
            ErrorCode::UnsupportedCodec => "unsupported_codec",
            ErrorCode::ProtocolMismatch => "protocol_mismatch",
            ErrorCode::AddressInUse => "address_in_use",
            ErrorCode::SessionMismatch => "session_mismatch",
            ErrorCode::NotLeader => "not_leader",
            ErrorCode::TokenRevoked => "token_revoked",
            ErrorCode::Kicked => "kicked",
            ErrorCode::NotWakeable => "not_wakeable",
            ErrorCode::WorkspaceConflict => "workspace_conflict",
            ErrorCode::ProxyOffline => "proxy_offline",
            ErrorCode::HarnessUnsupported => "harness_unsupported",
            ErrorCode::CredentialMismatch => "credential_mismatch",
            ErrorCode::CredentialExpired => "credential_expired",
            ErrorCode::CredentialRevoked => "credential_revoked",
            ErrorCode::CredentialExists => "credential_exists",
            ErrorCode::NotAuthorized => "not_authorized",
            ErrorCode::NameTaken => "name_taken",
            ErrorCode::AgentOnline => "agent_online",
            ErrorCode::AlreadyOnline => "already_online",
            ErrorCode::RequestIdReused => "request_id_reused",
            ErrorCode::HostOffline => "host_offline",
            ErrorCode::Internal => "internal",
        }
    }
}

#[derive(Debug, Error)]
pub enum HubError {
    #[error("invalid frame: {0}")]
    InvalidFrame(String),
    #[error("unauthorized")]
    Unauthorized,
    #[error("unknown agent: {0}")]
    UnknownAgent(String),
    #[error("ambiguous agent name: {0}")]
    AmbiguousAgent(String),
    #[error("not joined to room: {0}")]
    NotJoined(String),
    #[error("payload too large")]
    TooLarge,
    #[error("rate limited")]
    RateLimited,
    #[error("unsupported codec")]
    UnsupportedCodec,
    #[error("protocol mismatch")]
    ProtocolMismatch,
    #[error("address is bound to another session")]
    AddressInUse,
    #[error("session does not match the bound address")]
    SessionMismatch,
    #[error("leader role required")]
    NotLeader,
    #[error("token revoked")]
    TokenRevoked,
    #[error("kicked by the operator")]
    Kicked,
    #[error("agent is not wakeable")]
    NotWakeable,
    #[error("workspace role conflict")]
    WorkspaceConflict,
    #[error("proxy is offline")]
    ProxyOffline,
    #[error("harness is not supported by this proxy")]
    HarnessUnsupported,
    #[error("credential does not match the claimed identity")]
    CredentialMismatch,
    #[error("credential expired")]
    CredentialExpired,
    #[error("credential revoked")]
    CredentialRevoked,
    #[error("credential already exists")]
    CredentialExists,
    #[error("not authorized")]
    NotAuthorized,
    #[error("name already taken: {0}")]
    NameTaken(String),
    #[error("agent is online")]
    AgentOnline,
    #[error("agent is already online")]
    AlreadyOnline,
    #[error("host is offline")]
    HostOffline,
    #[error("internal error: {0}")]
    Internal(String),
}

impl HubError {
    pub fn internal(err: impl std::fmt::Display) -> Self {
        HubError::Internal(err.to_string())
    }

    pub fn code(&self) -> ErrorCode {
        match self {
            HubError::InvalidFrame(_) => ErrorCode::InvalidFrame,
            HubError::Unauthorized => ErrorCode::Unauthorized,
            HubError::UnknownAgent(_) => ErrorCode::UnknownAgent,
            HubError::AmbiguousAgent(_) => ErrorCode::AmbiguousAgent,
            HubError::NotJoined(_) => ErrorCode::NotJoined,
            HubError::TooLarge => ErrorCode::TooLarge,
            HubError::RateLimited => ErrorCode::RateLimited,
            HubError::UnsupportedCodec => ErrorCode::UnsupportedCodec,
            HubError::ProtocolMismatch => ErrorCode::ProtocolMismatch,
            HubError::AddressInUse => ErrorCode::AddressInUse,
            HubError::SessionMismatch => ErrorCode::SessionMismatch,
            HubError::NotLeader => ErrorCode::NotLeader,
            HubError::TokenRevoked => ErrorCode::TokenRevoked,
            HubError::Kicked => ErrorCode::Kicked,
            HubError::NotWakeable => ErrorCode::NotWakeable,
            HubError::WorkspaceConflict => ErrorCode::WorkspaceConflict,
            HubError::ProxyOffline => ErrorCode::ProxyOffline,
            HubError::HarnessUnsupported => ErrorCode::HarnessUnsupported,
            HubError::CredentialMismatch => ErrorCode::CredentialMismatch,
            HubError::CredentialExpired => ErrorCode::CredentialExpired,
            HubError::CredentialRevoked => ErrorCode::CredentialRevoked,
            HubError::CredentialExists => ErrorCode::CredentialExists,
            HubError::NotAuthorized => ErrorCode::NotAuthorized,
            HubError::NameTaken(_) => ErrorCode::NameTaken,
            HubError::AgentOnline => ErrorCode::AgentOnline,
            HubError::AlreadyOnline => ErrorCode::AlreadyOnline,
            HubError::HostOffline => ErrorCode::HostOffline,
            HubError::Internal(_) => ErrorCode::Internal,
        }
    }

    /// Client-facing message. Internal details are deliberately not exposed.
    pub fn public_message(&self) -> String {
        match self {
            HubError::Internal(_) => "internal error".to_string(),
            other => other.to_string(),
        }
    }

    /// HTTP status for this error when surfaced over the REST endpoints.
    pub fn http_status(&self) -> u16 {
        match self {
            HubError::Unauthorized => 401,
            HubError::CredentialMismatch
            | HubError::CredentialExpired
            | HubError::CredentialRevoked => 401,
            HubError::NotAuthorized => 403,
            HubError::CredentialExists => 409,
            HubError::NameTaken(_) | HubError::AgentOnline | HubError::AlreadyOnline => 409,
            HubError::HostOffline => 409,
            HubError::TooLarge => 413,
            HubError::RateLimited => 503,
            HubError::UnknownAgent(_) | HubError::NotJoined(_) => 404,
            HubError::AmbiguousAgent(_) => 409,
            HubError::UnsupportedCodec | HubError::ProtocolMismatch => 400,
            HubError::AddressInUse | HubError::WorkspaceConflict | HubError::ProxyOffline => 409,
            HubError::SessionMismatch | HubError::TokenRevoked => 401,
            HubError::NotLeader | HubError::Kicked => 403,
            HubError::NotWakeable => 404,
            HubError::HarnessUnsupported => 400,
            HubError::InvalidFrame(_) => 400,
            HubError::Internal(_) => 500,
        }
    }
}
