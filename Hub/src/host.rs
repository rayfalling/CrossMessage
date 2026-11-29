//! Remote-host registry and launch records (protocol v2, G6).

use serde::Serialize;
use uuid::Uuid;

use crate::protocol::{HostTemplate, LaunchState};

#[derive(Debug, Clone)]
pub struct HostConnection {
    pub conn_id: Uuid,
    pub address: String,
    pub templates: Vec<HostTemplate>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LaunchRecord {
    pub launch_id: Uuid,
    pub host_id: Uuid,
    pub agent_id: Uuid,
    pub template: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room: Option<String>,
    pub state: LaunchState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub created_at: i64,
}
