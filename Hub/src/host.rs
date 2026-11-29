//! Remote-host registry and launch records (protocol v2, G6).

use serde::Serialize;
use uuid::Uuid;

use crate::protocol::{HostTemplate, LaunchState};

/// `(wakeable, host_address)` for an agent launched by a currently online host.
pub fn wake_metadata(state: &crate::AppState, agent_id: Uuid) -> (bool, Option<String>) {
    let launch = state
        .launches
        .iter()
        .filter(|record| {
            record.agent_id == agent_id
                && !matches!(
                    record.state,
                    LaunchState::Exited
                        | LaunchState::Failed
                        | LaunchState::Stopped
                        | LaunchState::Unreachable
                )
        })
        .max_by_key(|record| record.created_at)
        .map(|record| record.host_id);
    match launch.and_then(|host_id| state.hosts.get(&host_id).map(|host| host.address.clone())) {
        Some(address) => (true, Some(address)),
        None => (false, None),
    }
}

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
