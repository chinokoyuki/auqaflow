use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const PROTOCOL_MAJOR: u32 = 1;
pub const PROTOCOL_MINOR: u32 = 0;
pub const PROTOCOL_VERSION_1_0: ProtocolVersion = ProtocolVersion { major: 1, minor: 0 };

pub const MAX_FRAME_BYTES: u32 = 1024 * 1024;
pub const DEFAULT_MAX_FRAME_BYTES: u32 = MAX_FRAME_BYTES;

pub const INITIALIZE_METHOD: &str = "initialize";
pub const HEALTH_METHOD: &str = "health";
pub const CAP_HEALTH: &str = "health";
pub const SERVER_CAPABILITIES: &[&str] = &[CAP_HEALTH];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProtocolVersion {
    pub major: u32,
    pub minor: u32,
}

impl ProtocolVersion {
    pub const fn new(major: u32, minor: u32) -> Self {
        Self { major, minor }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProtocolLimits {
    pub max_frame_bytes: u32,
    pub incomplete_frame_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InitializeParams {
    pub protocol_version: ProtocolVersion,
    pub client_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InitializeResult {
    pub protocol_version: ProtocolVersion,
    pub daemon_version: String,
    pub instance_id: String,
    pub process_id: u32,
    pub capabilities: Vec<String>,
    pub limits: ProtocolLimits,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HealthParams {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    Ok,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HealthResult {
    pub status: HealthStatus,
    pub instance_id: String,
    pub process_id: u32,
    pub protocol_version: ProtocolVersion,
    pub active_connections: u32,
    pub uptime_ms: u64,
}
