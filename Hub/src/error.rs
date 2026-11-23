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
            HubError::TooLarge => 413,
            HubError::RateLimited => 503,
            HubError::UnknownAgent(_) | HubError::NotJoined(_) => 404,
            HubError::AmbiguousAgent(_) => 409,
            HubError::UnsupportedCodec | HubError::ProtocolMismatch => 400,
            HubError::InvalidFrame(_) => 400,
            HubError::Internal(_) => 500,
        }
    }
}
