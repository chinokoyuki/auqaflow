use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const PROTOCOL_MAJOR: u32 = 1;
pub const PROTOCOL_MINOR: u32 = 4;
pub const PROTOCOL_VERSION_1_0: ProtocolVersion = ProtocolVersion { major: 1, minor: 0 };
pub const PROTOCOL_VERSION_1_1: ProtocolVersion = ProtocolVersion { major: 1, minor: 1 };
pub const PROTOCOL_VERSION_1_2: ProtocolVersion = ProtocolVersion { major: 1, minor: 2 };
pub const PROTOCOL_VERSION_1_3: ProtocolVersion = ProtocolVersion { major: 1, minor: 3 };
pub const PROTOCOL_VERSION_1_4: ProtocolVersion = ProtocolVersion { major: 1, minor: 4 };

pub const MAX_FRAME_BYTES: u32 = 1024 * 1024;
pub const DEFAULT_MAX_FRAME_BYTES: u32 = MAX_FRAME_BYTES;

pub const INITIALIZE_METHOD: &str = "initialize";
pub const HEALTH_METHOD: &str = "health";
pub const WORKSPACE_OPEN_METHOD: &str = "workspace.open";
pub const SESSION_CREATE_METHOD: &str = "session.create";
pub const SESSION_LIST_METHOD: &str = "session.list";
pub const SESSION_GET_METHOD: &str = "session.get";
pub const RUN_START_METHOD: &str = "run.start";
pub const RUN_GET_METHOD: &str = "run.get";
pub const RUN_CANCEL_METHOD: &str = "run.cancel";
pub const RUN_SUBSCRIBE_METHOD: &str = "run.subscribe";
pub const PROFILE_IMPORT_METHOD: &str = "profile.import";
pub const PROFILE_LIST_METHOD: &str = "profile.list";
pub const PROFILE_UPDATE_METHOD: &str = "profile.update";
pub const PROFILE_DELETE_METHOD: &str = "profile.delete";
pub const CREDENTIAL_SET_METHOD: &str = "credential.set";
pub const CREDENTIAL_CLEAR_METHOD: &str = "credential.clear";
pub const RUN_STREAM_START_METHOD: &str = "run.stream_start";
pub const RUN_OUTPUT_METHOD: &str = "run.output";
pub const CHAT_CONTEXT_PREVIEW_METHOD: &str = "chat.context_preview";
pub const CHAT_TURN_START_METHOD: &str = "chat.turn_start";
pub const CHAT_TURN_LOOKUP_METHOD: &str = "chat.turn_lookup";
pub const CHAT_HISTORY_METHOD: &str = "chat.history";

pub const CAP_HEALTH: &str = "health";
pub const CAP_WORKSPACE: &str = "workspace";
pub const CAP_SESSION: &str = "session";
pub const CAP_RUN: &str = "run";
pub const CAP_EVENTS: &str = "events";
pub const CAP_PROFILE: &str = "profile";
pub const CAP_CREDENTIAL: &str = "credential";
pub const CAP_RUN_STREAM: &str = "run_stream";
pub const CAP_CHAT: &str = "chat";
pub const SERVER_CAPABILITIES: &[&str] = &[
    CAP_HEALTH,
    CAP_WORKSPACE,
    CAP_SESSION,
    CAP_RUN,
    CAP_EVENTS,
    CAP_PROFILE,
    CAP_CREDENTIAL,
    CAP_RUN_STREAM,
    CAP_CHAT,
];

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_identity: Option<String>,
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
